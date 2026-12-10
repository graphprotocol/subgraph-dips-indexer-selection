"""
Indexer selection algorithm for IISA.

Selects the best indexers for subgraphs by a total score, uptime x freshness x quality x
value x stake-to-fees, built from latency, uptime, freshness, success rate, prices and stake
set against fees.
"""

import logging
import math
import time
from collections.abc import Collection, Mapping
from types import MappingProxyType
from typing import Any, Callable, NamedTuple, NewType, Optional, Union, cast

import numpy as np
import pandas as pd

from .log_limit import LogLimit
from .score_columns import (
    CONTRACT_MINIMUM_RATIO,
    COUNTED_STAKE,
    LAST_KNOWN_SLASHABLE_STAKE,
    LATENCY_MS,
    NORM_LAT_LIN_REG_COEFFICIENT,
    NORM_STAKE_TO_FEES,
    SEL_BASE_PRICE,
    SEL_ENTITY_PRICE,
    SEL_LATENCY_CI,
    STAKE_READ_AT,
    TOTAL_QUERY_FEES,
)
from .share_score import shaped_share

__all__ = [
    "IndexerSelector",
    "Pick",
    "Step",
    "contract_minimum_ratio",
    "holds_stake_reading",
    "read_metric",
    "DeploymentId",
    "IndexerId",
    "IpfsHashStr",
    "EthAddressStr",
    "QueryIdStr",
]

# Type aliases for domain concepts
QueryIdStr = NewType("QueryIdStr", str)
IpfsHashStr = NewType("IpfsHashStr", str)
DeploymentId = IpfsHashStr
EthAddressStr = NewType("EthAddressStr", str)
IndexerId = EthAddressStr

# Module-level logger
logger = logging.getLogger(__name__)

# Selection's 3 cut-offs are fractions of B, the best total a request can pick from, since a
# product runs low (a good indexer totals about 0.5 at most) and fixed numbers would bite too hard.
# A group member totalling under this fraction of B can be replaced...
MIN_INDEXER_SCORE = 0.15

# ...but only by a candidate whose total beats the member's by more than this fraction of B.
REPLACEMENT_MARGIN = 0.50

# Once the group has a synced indexer, not counting a member being replaced, a candidate that
# says it has synced keeps its head start over the others only while its total is at least this
# fraction of B; below it, it competes on its total alone.
MIN_SYNCED_THRESHOLD = 0.60

# An indexer's total is uptime x freshness x quality x value x stake-to-fees, each in [0, 1];
# docs/scoring.md sets the formula out in full. Quality and value are weighted averages of
# their parts.
QUALITY_SUCCESS_RATE_WEIGHT = 0.2
QUALITY_LATENCY_WEIGHT = 0.8
VALUE_BASE_PRICE_WEIGHT = 0.8
VALUE_ENTITY_PRICE_WEIGHT = 0.2

# Each part's weight within its factor, by the metric its norm_ column is named after.
QUALITY_WEIGHTS: Mapping[str, float] = MappingProxyType(
    {
        "success_rate": QUALITY_SUCCESS_RATE_WEIGHT,
        "lat_lin_reg_coefficient": QUALITY_LATENCY_WEIGHT,
    }
)
VALUE_WEIGHTS: Mapping[str, float] = MappingProxyType(
    {
        "base_price_per_epoch": VALUE_BASE_PRICE_WEIGHT,
        "price_per_entity": VALUE_ENTITY_PRICE_WEIGHT,
    }
)

# The contract minimum stake-to-fees ratio for scores that carry none, as from a score job older
# than the field: SubgraphService's value in December 2026. A ratio at or below the minimum
# scores 0 on stake-to-fees.
FALLBACK_CONTRACT_MINIMUM_RATIO = 10

# The score job pushes stake in wei, 10^18 to 1 GRT, beside fees in GRT. The selector reads
# stake in GRT, so that a stake-to-fees ratio is of GRT to GRT.
WEI_PER_GRT = 10**18

# Fees in a stake-to-fees ratio cover the 28 days the score job sums query fees over, while
# prices are quoted per 30 days, so a price counts for 28/30 of itself among the fees.
QUERY_FEE_WINDOW_DAYS = 28
PRICE_PERIOD_DAYS = 30
# A per-entity price is quoted per billion entities.
ENTITIES_PER_ENTITY_PRICE = 1_000_000_000

# The score job's chain blend, chain_quality.PRIOR_QUERIES and FULL_WEIGHT_QUERIES, which the
# service only reports; docs/scoring.md's constants table ties these copies to the job's.
BLEND_PRIOR_QUERIES = 250
BLEND_FULL_WEIGHT_QUERIES = 10_000

# The 5 factors whose product is the total, in the order they are reported.
SCORE_FACTORS = ("uptime", "freshness", "quality", "value", "stake_to_fees")


class Pick(NamedTuple):
    """How 1 search for an indexer to add or swap in ended, noted as it happened so the record
    of a selection holds what the search saw, not a later reading of it.

    ``pool`` is the pool the indexer stood in and ``row`` its scored row at that moment, which
    a later scoring of everyone leaves as it was. ``kept_spread`` is False when no candidate
    kept the group spread, so the best total was taken regardless. ``passed_over`` lists the
    candidates ranked ahead that were skipped because they would not have kept it spread, and
    ``pools`` pairs every candidate in the search with its pool.
    """

    indexer: IndexerId
    pool: str
    row: pd.Series
    kept_spread: bool
    passed_over: list[IndexerId]
    pools: list[tuple[IndexerId, str]]


class Step(NamedTuple):
    """1 change a selection made to the group, noted as it happened: ``indexer`` was "added",
    "removed", or swapped in for the member ``replaced``. ``pick`` is the search that found an
    indexer added or swapped in. For a removal, ``score`` is the total it was decided on, and
    ``kept_spread`` is False when no removal could keep the group spread.
    """

    action: str
    indexer: IndexerId
    replaced: Optional[IndexerId] = None
    pick: Optional[Pick] = None
    score: Optional[float] = None
    kept_spread: Optional[bool] = None


class IndexerSelector:
    """Score and pick the best indexers for one subgraph deployment, honouring the denylist and
    decentralisation floor. Built for a single add-or-replace, then discarded: whether it adds
    or replaces depends on how many indexers already serve the subgraph and how their quality
    compares to the best alternative.
    """

    def __init__(
        self,
        history: pd.DataFrame,
        deployment_id: DeploymentId,
        existing_agreements: Optional[dict[DeploymentId, list[IndexerId]]] = None,
        pending_agreements: Optional[dict[DeploymentId, list[IndexerId]]] = None,
        declined_indexers: Optional[dict[DeploymentId, list[IndexerId]]] = None,
        indexer_denylist: Optional[list[IndexerId]] = None,
        target_size: int = 3,
        optimistic_dips_fees: Optional[dict[str, float]] = None,
        price_ceiling: Optional[float] = None,
        synced_indexers: Optional[set[IndexerId]] = None,
        stale_indexers: Optional[list[IndexerId]] = None,
        entity_price_ceiling: Optional[float] = None,
        entity_count: Optional[int] = None,
        agreement_cap: Optional[float] = None,
    ):
        """Run scoring for one deployment. optimistic_dips_fees, in GRT per 28 days, join the fees
        of indexers that already hold agreements; price_ceiling and entity_price_ceiling are the
        payer's ceilings the 2 prices are scored against; entity_count and agreement_cap price
        each challenger's fee for this agreement (see _own_agreement_fees); synced_indexers are
        preferred so queries serve right after acceptance; stale_indexers fill only places nobody
        else can."""
        self.data = pd.DataFrame(history)
        self.deployment_id = deployment_id
        self.existing_agreements = existing_agreements or {}
        self.pending_agreements = pending_agreements or {}
        self.declined_indexers = declined_indexers or {}
        self.indexer_denylist = indexer_denylist or []
        self.target_size = target_size
        self.optimistic_dips_fees = optimistic_dips_fees or {}
        self.price_ceiling = price_ceiling
        self.entity_price_ceiling = entity_price_ceiling
        self.entity_count = entity_count
        self.agreement_cap = agreement_cap
        self.synced_indexers = {s.lower() for s in synced_indexers} if synced_indexers else set()
        self.stale_indexers = list(stale_indexers or [])
        # Set once no other candidate is left, so the stale ones may fill the remaining places.
        self._filling_with_stale = False
        self.current_group: list[IndexerId] = []
        self.initial_group: list[IndexerId] = []
        # Every candidate that could, at some pick, have been chosen ahead of the rest because
        # it says it has synced.
        self._preferred_on_a_claim: set[IndexerId] = set()
        # Each change to the group in order, the search that ended last, and the search behind
        # each swap still being weighed, all for the selection's record.
        self.steps: list[Step] = []
        self._last_pick: Optional[Pick] = None
        self._swap_picks: dict[IndexerId, Optional[Pick]] = {}

        self._process_data()

        logger.info(
            "IndexerSelector completed: deployment=%s target=%d initial=%d final=%d",
            self.deployment_id,
            self.target_size,
            len(self.initial_group),
            len(self.current_group),
        )

    def update_indexer_denylist_cancel_indexing_agreements(self, indexer_denylist):
        """Cancel outstanding agreements for indexers on the denylist.

        Does not reassign; the periodic process_subgraph loop picks up the
        resulting under-staffed subgraphs. Returns a map of denied indexer to
        the subgraphs it was removed from.
        """
        #
        self.indexer_denylist = indexer_denylist

        cancelled_agreements = {}

        for subgraph, indexers in self.existing_agreements.items():
            for indexer in indexers:
                if indexer in indexer_denylist:
                    # If indexer not already in cancelled_agreements, create new key-value
                    if indexer not in cancelled_agreements:
                        cancelled_agreements[indexer] = []
                    # Add subgraphs the blocked indexer loses.
                    cancelled_agreements[indexer].append(subgraph)

        return cancelled_agreements

    def get_indexer_selections(self):
        """Return (added, removed) indexers as the diff of initial vs current group.

        Each is a {deployment_id: [indexers]} dict, empty when nothing changed.
        """
        # Compare initial and current groups to determine changes
        added = set(self.current_group) - set(self.initial_group)
        cancelled = set(self.initial_group) - set(self.current_group)

        # Create dictionaries with subgraph_id as key and list of indexers as value
        added_dict = {self.deployment_id: list(added)} if added else {}
        cancelled_dict = {self.deployment_id: list(cancelled)} if cancelled else {}

        # Return two separate dictionaries
        return added_dict, cancelled_dict

    def _process_data(self):
        """
        Process data by normalizing metrics and calculating total scores.
        """
        # Dipper's expected fees from accepted agreements join each indexer's query fees when
        # stake-to-fees is scored (see _fees_counted), so it can tell indexers apart even
        # before on-chain payment claims appear.
        if self.optimistic_dips_fees and "indexer" in self.data.columns:
            held = self.data["indexer"].map(self.optimistic_dips_fees).fillna(0.0)
            logger.info(
                "deployment=%s counting optimistic DIPs fees for %d/%d indexers",
                self.deployment_id,
                (held > 0).sum(),
                len(self.data),
            )

        # Get the current group of indexers for the subgraph using '_get_current_group'
        self.current_group = self._get_current_group()
        self.initial_group = list(self.current_group)
        logger.debug(
            "deployment=%s current_group=%s (%d indexers)",
            self.deployment_id,
            [addr[:10] for addr in self.current_group],
            len(self.current_group),
        )

        # Normalize metrics and calculate scores, keeping the inputs to score again should the
        # stale candidates have to fill places.
        self._unscored = self.data.copy()
        self.data = self._normalize_and_score()

        if not self.data.empty and "weighted_score" in self.data.columns:
            top = self.data.nlargest(5, "weighted_score")[["indexer", "weighted_score"]]
            logger.debug(
                "deployment=%s top_5_scores: %s",
                self.deployment_id,
                [
                    (row["indexer"][:10], round(row["weighted_score"], 4))
                    for _, row in top.iterrows()
                ],
            )

        # Call _assign_indexers_to_subgraph to assign/replace/remove an indexer on the subgraph.
        self._assign_indexers_to_subgraph()

    def _get_current_group(self):
        """
        Get the current group of indexers assigned to a subgraph.

        :return: Indexers assigned to self.deployment_id, or []. A list of its own, so the
            picks added to it later never reach the caller's list.
        """
        # Check if the subgraph_id exists in the agreements and return the corresponding indexers
        return list(self.existing_agreements.get(self.deployment_id, []))

    def _normalize_and_score(self):
        """Normalise the metrics and work out each indexer's total, kept in weighted_score, the
        name the total has always had, beside its 5 factors in factor_ columns.

        Returns the processed DataFrame; on a normalisation or scoring error it
        falls back to raw data / NaN scores rather than raising.
        """
        try:
            normalized_data = _normalize_metrics(
                self.data,
                price_ceiling=self.price_ceiling,
                scale_rows=self._scale_rows(),
                entity_price_ceiling=self.entity_price_ceiling,
                dips_fees=self.optimistic_dips_fees,
                members=self.initial_group,
                entity_count=self.entity_count,
                agreement_cap=self.agreement_cap,
            )
            logger.debug(
                "deployment=%s normalized %d indexers",
                self.deployment_id,
                len(normalized_data),
            )
        except Exception as e:
            logger.error(
                "Unexpected error when trying normalize_metrics(self.data): %s",
                e,
            )
            normalized_data = self.data

        try:
            factors = _score_factors(normalized_data)
            for factor in SCORE_FACTORS:
                normalized_data[f"factor_{factor}"] = factors[factor]
            normalized_data["weighted_score"] = factors.prod(axis=1)
        except Exception as e:
            logger.error(f"Unexpected error when trying to score the indexers: {e}")
            normalized_data["weighted_score"] = np.nan

        return normalized_data

    def _scale_rows(self) -> Optional[pd.Series]:
        """Rows that set each metric's scale: the group plus every indexer this request can pick.

        Blocked and declined indexers are left out even when in the group, so one with an
        extreme value can't stretch a metric's scale for every real candidate.
        """
        if "indexer" not in self.data.columns:
            return None
        blocked = set(self.indexer_denylist) | set(
            self.declined_indexers.get(self.deployment_id, [])
        )
        unpickable = self._unpickable_indexers(for_a_fill_in=self._filling_with_stale)
        excluded = (unpickable - set(self.current_group)) | blocked
        return ~self.data["indexer"].isin(excluded)

    @property
    def stake_to_fees_left_out(self) -> bool:
        """Whether, as the selection ended, stake-to-fees was left out and every candidate
        counted as 1 on it: no indexer that set the scale had a stake reading, or none had a
        stake-to-fees ratio above the contract minimum.
        """
        scores = self.data.get(NORM_STAKE_TO_FEES)
        return scores is not None and len(scores) > 0 and bool(scores.isna().all())

    def _assign_indexers_to_subgraph(self):
        """
        Assign indexers to subgraph based on total scores and decentralization requirements.

        Use the methods _add_indexers_to_group and _replace_underperforming_indexers to
        assign indexers to the subgraph in question.
        """
        if len(self.current_group) < self.target_size:
            action = "add"
        elif len(self.current_group) > self.target_size:
            action = "remove"
        else:
            action = "replace_check"
        logger.info(
            "deployment=%s assigning: current_size=%d target_size=%d action=%s",
            self.deployment_id,
            len(self.current_group),
            self.target_size,
            action,
        )
        # Under-staffed: add indexers
        if len(self.current_group) < self.target_size:
            self._add_indexers_to_group()

        # Over-staffed: remove worst indexers
        if len(self.current_group) > self.target_size:
            self._remove_indexers_from_group()

        # At target: check for underperforming replacements
        if len(self.current_group) == self.target_size:
            self._replace_underperforming_indexers()

    def _add_indexers_to_group(self):
        """
        Add indexers to the group to meet the required number of indexers.
        """
        # While the group has less than target_size indexers, select the best indexer to add
        while len(self.current_group) < self.target_size:
            next_indexer = self._find_best_replacement_or_select_best_indexer()

            # Add the best indexer to the group
            if next_indexer:
                self.current_group.append(next_indexer)
                self.steps.append(Step("added", next_indexer, pick=self._pick_of(next_indexer)))
                logger.info(
                    "deployment=%s added indexer %s to group (%d/%d)",
                    self.deployment_id,
                    next_indexer[:10],
                    len(self.current_group),
                    self.target_size,
                )

            # With no other candidate left, the stale ones fill what remains.
            elif self._start_filling_with_stale():
                continue

            # If there are no indexers available, do nothing.
            else:
                logger.info(
                    "deployment=%s no more candidates available, group is %d/%d",
                    self.deployment_id,
                    len(self.current_group),
                    self.target_size,
                )
                break

    def _start_filling_with_stale(self) -> bool:
        """Let the stale candidates fill the group's remaining places, and score everyone again
        with them setting each metric's scale. False when they already may, or there are none.
        A full group is worth more than a group of fresh indexers only, so a stale candidate
        gets a place no fresh one can take, but never replaces a member.
        """
        if self._filling_with_stale or not self.stale_indexers:
            return False
        self._filling_with_stale = True
        self.data = self._unscored.copy()
        self.data = self._normalize_and_score()
        logger.info(
            "deployment=%s no fresh candidate left, group is %d/%d; filling from %d stale",
            self.deployment_id,
            len(self.current_group),
            self.target_size,
            len(self.stale_indexers),
        )
        return True

    def _meets_decentralization_requirements(
        self, new_indexer: IndexerId, replacing_indexer: Optional[IndexerId] = None
    ) -> bool:
        """Check the resulting group keeps >=2 unique orgs and >=2 locations.

        Builds the group as current + new (or, when replacing_indexer is set,
        current - replacing + new). Groups of fewer than 2 indexers always pass.
        Returns True when the decentralisation floor is met.
        """
        # Build the resulting group
        if replacing_indexer:
            # Replacement scenario: remove old, add new
            new_group = [i for i in self.current_group if i != replacing_indexer] + [new_indexer]
        else:
            # Addition scenario: just add new
            new_group = self.current_group + [new_indexer]

        # If resulting group has fewer than 2 indexers, no decentralisation check needed
        if len(new_group) < 2:
            return True

        locations, orgs = self._count_locations_and_orgs(new_group)

        # Return True if decentralisation requirements are met
        meets = locations >= 2 and orgs >= 2
        if not meets:
            logger.debug(
                "deployment=%s decentralization check failed for %s: "
                "locations=%d orgs=%d (need 2 each)",
                self.deployment_id,
                new_indexer[:10],
                locations,
                orgs,
            )
        return meets

    def _count_locations_and_orgs(self, group: list[IndexerId]) -> tuple[int, int]:
        """Count the distinct locations and orgs among the group's rows. Values are compared
        as text, since a pushed list or object cannot be compared as it is.
        """
        rows = self.data[self.data["indexer"].isin(group)]
        return (
            rows["destination_loc"].astype(str).nunique(dropna=False),
            rows["org"].astype(str).nunique(dropna=False),
        )

    def _remove_indexers_from_group(self):
        """Remove the lowest-scoring member whose removal keeps the group spread over 2 operators
        and 2 locations, until the group is down to target_size. When none does, as when members
        share an operator or a location, the lowest scorer goes anyway. A group of 1 needs no
        spread, so a target of 1 keeps the best scorer. A member with no score counts as 0.
        """
        if len(self.current_group) <= self.target_size:
            return
        totals = self._member_totals()
        if totals is None:
            return
        ranked = sorted(self.current_group, key=totals.__getitem__)
        spread_needed = self.target_size >= 2
        spread_possible = spread_needed
        while len(self.current_group) > self.target_size:
            member = ranked[0]
            if spread_possible:
                keeper = next((m for m in ranked if self._keeps_spread_without(m)), None)
                # Removing members only narrows the group, so once no removal keeps it spread
                # none ever will, and the rest go lowest first without checking again.
                spread_possible = keeper is not None
                if keeper is not None:
                    member = keeper
            ranked.remove(member)
            # Trimming to 1 has no spread to keep, so its removals say nothing about it.
            kept_spread = spread_possible if spread_needed else None
            self._remove_member(member, totals[member], kept_spread=kept_spread)

    def _member_totals(self) -> Optional[dict[IndexerId, float]]:
        """Each member's total, 0 for a member with no score row; None, logged, when no member
        has a usable total, as when scoring failed, so trimming would cancel members at random.
        """
        scored = {member: self._score_of(member) for member in self.current_group}
        totals = {member: total or 0.0 for member, total in scored.items()}
        if all(total is None for total in scored.values()) or any(map(pd.isna, totals.values())):
            logger.error(
                "deployment=%s kept a group of %d above its target of %d: no member has a usable "
                "total, as when scoring failed, so trimming would cancel members at random",
                self.deployment_id,
                len(self.current_group),
                self.target_size,
            )
            return None
        return totals

    def _keeps_spread_without(self, member: IndexerId) -> bool:
        rest = self.current_group.copy()
        rest.remove(member)
        return bool(self._meets_decentralization_requirements_indexer_removal(rest))

    def _remove_member(self, indexer: IndexerId, score: float, kept_spread: Optional[bool]) -> None:
        self.current_group.remove(indexer)
        self.steps.append(Step("removed", indexer, score=score, kept_spread=kept_spread))
        logger.info(
            "deployment=%s removed worst indexer %s (score=%.4f, group now %d/%d)%s",
            self.deployment_id,
            indexer[:10],
            score,
            len(self.current_group),
            self.target_size,
            ", without keeping the group spread, since no removal could"
            if kept_spread is False
            else "",
        )

    def _meets_decentralization_requirements_indexer_removal(self, group):
        """
        Check if the group meets decentralisation requirements after removing an indexer.

        The group must have at least 2 unique organizations and 2 unique locations.
        """
        if len(group) < 2:
            return False

        locations, orgs = self._count_locations_and_orgs(group)

        # Return 'True' if decentralisation requirements are hit
        if locations >= 2 and orgs >= 2:
            return True

        # Otherwise 'False'
        return False

    def _replace_underperforming_indexers(self) -> None:
        """Replace indexers below MIN_INDEXER_SCORE with much better candidates.
        Only a poor performer (< MIN_INDEXER_SCORE) is swapped, and only for a
        candidate scoring at least REPLACEMENT_MARGIN higher, so adequate indexers
        stay put and marginal churn is avoided. A bad indexer with no good
        replacement is kept. Loops until no beneficial swap remains.
        """
        # Track indexers added in this call - don't replace them
        added_this_call: set[IndexerId] = set()

        while True:
            best_swap = self._find_best_swap(added_this_call)

            if best_swap:
                old_indexer, new_indexer, improvement = best_swap
                self.current_group.remove(old_indexer)
                self.current_group.append(new_indexer)
                added_this_call.add(new_indexer)
                pick = self._swap_picks.get(old_indexer)
                found = pick if pick is not None and pick.indexer == new_indexer else None
                self.steps.append(Step("replaced", new_indexer, old_indexer, found))
                logger.info(
                    "deployment=%s replaced indexer %s with %s (improvement=%.4f)",
                    self.deployment_id,
                    old_indexer[:10],
                    new_indexer[:10],
                    improvement,
                )
            else:
                logger.debug(
                    "deployment=%s no more beneficial replacements found",
                    self.deployment_id,
                )
                break  # No more beneficial replacements available

    def _best_candidate_total(self, candidates: Optional[pd.DataFrame] = None) -> float:
        """B: the best total among the candidates the pick at hand can choose from, which
        scales the cut-offs, or 0 when there is none. ``candidates`` are those for an add, which
        are the stale ones once they fill the places no fresh candidate can. By default they are
        those a replacement can draw on, which are never stale.
        """
        if candidates is None:
            candidates = self.data[~self.data["indexer"].isin(self._unpickable_indexers())]
        best = candidates["weighted_score"].max()
        return float(best) if pd.notna(best) else 0.0

    def _score_of(self, indexer: IndexerId) -> Optional[float]:
        """Total from the indexer's first row, or None when it has no row."""
        rows = self.data[self.data["indexer"] == indexer]
        if rows.empty:
            return None
        return cast(float, rows["weighted_score"].iloc[0])

    def _find_best_swap(
        self, added_this_call: set[IndexerId]
    ) -> Optional[tuple[IndexerId, IndexerId, float]]:
        """Return (existing, candidate, improvement) for the group member whose
        replacement gains the most, or None when no member has a beneficial swap.
        Members in added_this_call are not replaced. On equal improvement the
        member earlier in the group wins.
        """
        best_swap: Optional[tuple[IndexerId, IndexerId, float]] = None
        for existing_indexer in self.current_group:
            # Don't replace indexers we just added in this call
            if existing_indexer in added_this_call:
                continue
            swap = self._swap_for(existing_indexer)
            if swap is not None and (best_swap is None or swap[2] > best_swap[2]):
                best_swap = swap
        return best_swap

    def _swap_for(
        self, existing_indexer: IndexerId
    ) -> Optional[tuple[IndexerId, IndexerId, float]]:
        """Return (existing_indexer, candidate, improvement) when existing_indexer scores below
        MIN_INDEXER_SCORE of B and a candidate beats it by more than REPLACEMENT_MARGIN of B;
        None otherwise. A synced candidate is tried first, and when it gains too little the best
        candidate whatever its sync status is tried, so the search doesn't end there.
        """
        current_score = self._score_of(existing_indexer)
        if current_score is None:
            return None

        best = self._best_candidate_total()
        # Only consider replacing indexers below the minimum threshold
        if current_score >= MIN_INDEXER_SCORE * best:
            logger.debug(
                "deployment=%s indexer %s score=%.4f >= threshold=%.4f, no replacement needed",
                self.deployment_id,
                existing_indexer[:10],
                current_score,
                MIN_INDEXER_SCORE * best,
            )
            return None

        # Find the best candidate for replacing this specific indexer, preferring a synced one
        # first and then, if that gains too little, picking as if nobody were synced.
        for prefer_synced in (True, False) if self.synced_indexers else (True,):
            candidate = self._find_best_replacement_or_select_best_indexer(
                replacing_indexer=existing_indexer, prefer_synced=prefer_synced
            )
            if not candidate:
                continue
            candidate_score = self._score_of(candidate)
            # Only replace if candidate is significantly better
            margin = REPLACEMENT_MARGIN * best
            if candidate_score is not None and candidate_score > current_score + margin:
                self._swap_picks[existing_indexer] = self._last_pick
                return existing_indexer, candidate, candidate_score - current_score
        return None

    def _unpickable_lists(self, for_a_fill_in: bool = False) -> dict[str, list[IndexerId]]:
        """The indexers this request can't pick, listed under why: already in the group, on the
        denylist, with a pending (unaccepted) agreement on any subgraph, that declined this
        subgraph, or marked stale, unless the pick is to fill a place no other candidate can.
        """
        return {
            "in_group": self.current_group,
            "blocklisted": self.indexer_denylist,
            "pending_agreement": [
                indexer for pending in self.pending_agreements.values() for indexer in pending
            ],
            "declined": self.declined_indexers.get(self.deployment_id, []),
            "stale": [] if for_a_fill_in else self.stale_indexers,
        }

    def _unpickable_indexers(self, for_a_fill_in: bool = False) -> set[IndexerId]:
        """Indexers this request can't pick (see _unpickable_lists for why each is one)."""
        lists = self._unpickable_lists(for_a_fill_in)
        return {indexer for listed in lists.values() for indexer in listed}

    def left_out_reasons(self) -> dict[str, list[str]]:
        """Why each indexer outside the group could not be picked as the selection ended, as
        every reason that applies: "blocklisted", "pending_agreement", "declined" and "stale".
        A stale indexer is left out of this once the stale candidates could fill places. Read
        from the lists _unpickable_indexers is built from, so the 2 can't disagree.
        """
        lists = self._unpickable_lists(for_a_fill_in=self._filling_with_stale)
        group = set(lists.pop("in_group"))
        reasons: dict[str, list[str]] = {}
        for reason, listed in lists.items():
            for indexer in dict.fromkeys(listed):
                if indexer not in group:
                    reasons.setdefault(indexer, []).append(reason)
        return reasons

    @property
    def filled_with_stale(self) -> bool:
        """Whether no fresh candidate was left, so the stale ones could fill places."""
        return self._filling_with_stale

    def group_is_spread(self) -> Optional[bool]:
        """Whether the group as it stands holds at least 2 operators and 2 locations, counted as
        every pick's check counts them. None for a group of fewer than 2, which has no such
        floor to meet.
        """
        if len(self.current_group) < 2:
            return None
        locations, orgs = self._count_locations_and_orgs(self.current_group)
        return locations >= 2 and orgs >= 2

    def _pick_of(self, indexer: IndexerId) -> Optional[Pick]:
        """The search that ended last, if it is the one that found ``indexer``."""
        pick = self._last_pick
        return pick if pick is not None and pick.indexer == indexer else None

    def preferred_on_a_claim(self) -> list[IndexerId]:
        """Every candidate that this selection could have picked ahead of the rest because it
        says it has synced the deployment, best score first, whether or not it was picked.
        Empty when the selection never looked for an indexer to add or swap in. See
        _note_claims_that_could_win for which candidates those are. Members of the starting
        group are never listed, even one that left the group and was weighed as a candidate.
        """
        members = {member.lower() for member in self.initial_group}
        listed = {i for i in self._preferred_on_a_claim if i.lower() not in members}
        rows = self.data[self.data["indexer"].isin(listed)]
        ranked = rows.sort_values(by="weighted_score", ascending=False)
        return cast(list[IndexerId], list(dict.fromkeys(ranked["indexer"])))

    def _note_claims_that_could_win(
        self, candidates: pd.DataFrame, replacing_indexer: Optional[IndexerId]
    ) -> None:
        """Record the candidates this pick could choose because they say they have synced: those
        drawn from first (see _synced_first) that also keep the group decentralised and, when a
        member is being replaced, beat it by more than REPLACEMENT_MARGIN of B. Any other
        candidate is picked on its score alone, so its claim changes nothing here.
        """
        if not self.synced_indexers:
            return
        ahead = self._synced_first(candidates, replacing_indexer)
        if replacing_indexer is not None:
            replaced_score = self._score_of(replacing_indexer)
            if replaced_score is None:
                return
            margin = REPLACEMENT_MARGIN * self._best_candidate_total(candidates)
            ahead = ahead[ahead["weighted_score"] > replaced_score + margin]
        self._preferred_on_a_claim.update(
            indexer
            for indexer in ahead["indexer"]
            if self._meets_decentralization_requirements(indexer, replacing_indexer)
        )

    def _find_best_replacement_or_select_best_indexer(
        self, replacing_indexer: Optional[IndexerId] = None, prefer_synced: bool = True
    ) -> Optional[IndexerId]:
        """Pick the highest-scoring eligible indexer to add, or to replace replacing_indexer
        (left out of the group for the decentralisation check and the synced head start).
        None if none qualify. Unpickable indexers are skipped (see _unpickable_indexers).
        prefer_synced, when False, ranks candidates on score alone, as if none were synced.
        """
        self._last_pick = None
        # A stale candidate can fill an empty place once no other is left, but never replace.
        fill_in = self._filling_with_stale and replacing_indexer is None
        unpickable_indexers = self._unpickable_indexers(for_a_fill_in=fill_in)
        logger.debug(
            "deployment=%s unpickable: %d in_group, %d denylisted, %d pending, %d declined",
            self.deployment_id,
            len(self.current_group),
            len(self.indexer_denylist),
            sum(len(v) for v in self.pending_agreements.values()),
            len(self.declined_indexers.get(self.deployment_id, [])),
        )

        # The candidates we could select are those that are not unpickable
        candidates = self.data[~self.data["indexer"].isin(unpickable_indexers)]

        # Sort the candidates by total, highest first
        candidates = candidates.sort_values(by="weighted_score", ascending=False)
        self._note_claims_that_could_win(candidates, replacing_indexer)
        logger.debug(
            "deployment=%s candidates: %d eligible out of %d total (excluded %d unpickable)",
            self.deployment_id,
            len(candidates),
            len(self.data),
            len(unpickable_indexers),
        )

        # Iterate pools in order, checking decentralisation
        pools = (
            self._candidate_pools(candidates, replacing_indexer)
            if prefer_synced
            else [("all", candidates)]
        )
        pool_of = [(indexer, name) for name, pool_df in pools for indexer in pool_df["indexer"]]
        passed_over: list[IndexerId] = []
        for pool_name, pool_df in pools:
            for indexer in pool_df["indexer"]:
                if self._meets_decentralization_requirements(
                    indexer, replacing_indexer=replacing_indexer
                ):
                    score = pool_df[pool_df["indexer"] == indexer]["weighted_score"].iloc[0]
                    logger.info(
                        "deployment=%s selected %s indexer %s (score=%.4f, meets decentralization)",
                        self.deployment_id,
                        pool_name,
                        indexer[:10],
                        score,
                    )
                    row = pool_df[pool_df["indexer"] == indexer].iloc[0]
                    self._last_pick = Pick(indexer, pool_name, row, True, passed_over, pool_of)
                    return cast(EthAddressStr, indexer)
                passed_over.append(indexer)

        # Fallback: best scorer regardless of decentralisation or
        # sync status. Decentralisation is best-effort.
        if not candidates.empty:
            fallback = candidates["indexer"].iloc[0]
            fallback_score = candidates["weighted_score"].iloc[0]
            pool = next((name for indexer, name in pool_of if indexer == fallback), "all")
            self._last_pick = Pick(fallback, pool, candidates.iloc[0], False, [], pool_of)
            logger.debug(
                "deployment=%s no candidate meets decentralization, "
                "falling back to best scorer %s (score=%.4f)",
                self.deployment_id,
                fallback[:10],
                fallback_score,
            )
            return cast(EthAddressStr, fallback)

        logger.info(
            "deployment=%s zero candidates remain after filtering %d total indexers",
            self.deployment_id,
            len(self.data),
        )
        return None

    def _candidate_pools(
        self, candidates: pd.DataFrame, replacing_indexer: Optional[IndexerId] = None
    ) -> list[tuple[str, pd.DataFrame]]:
        """Split score-sorted candidates into named pools, drawn from in order.

        Prefer already-synced candidates so queries serve right after acceptance: the first
        synced indexer, with a member being replaced not counted, gets in at any score, later
        ones must reach MIN_SYNCED_THRESHOLD of B or fall back to competing on merit.
        """
        if not self.synced_indexers:
            return [("all", candidates)]

        synced = self._synced_first(candidates, replacing_indexer)
        unsynced = candidates[~candidates["indexer"].isin(synced["indexer"])]
        logger.info(
            "deployment=%s candidates: %d synced eligible, %d unsynced (group_has_synced=%s)",
            self.deployment_id,
            len(synced),
            len(unsynced),
            self._group_has_synced(replacing_indexer),
        )
        return [("synced", synced), ("unsynced", unsynced)]

    def _group_has_synced(self, replacing_indexer: Optional[IndexerId] = None) -> bool:
        """Whether anyone in the group as it stands, earlier picks included, says it has synced.
        A member being replaced doesn't count, since it leaves the group if the swap goes ahead.
        """
        group = {i.lower() for i in self.current_group}
        if replacing_indexer is not None:
            group.discard(replacing_indexer.lower())
        return bool(group & self.synced_indexers)

    def _synced_first(
        self, candidates: pd.DataFrame, replacing_indexer: Optional[IndexerId] = None
    ) -> pd.DataFrame:
        """The candidates drawn from first because they say they have synced the deployment.
        replacing_indexer, when set, is the member the pick would replace.
        """
        all_synced_candidates = candidates[
            candidates["indexer"].str.lower().isin(self.synced_indexers)
        ]
        if self._group_has_synced(replacing_indexer):
            # Already have a synced indexer: threshold applies
            threshold = MIN_SYNCED_THRESHOLD * self._best_candidate_total(candidates)
            return all_synced_candidates[all_synced_candidates["weighted_score"] >= threshold]
        # No synced indexer yet: first one gets in at any score
        return all_synced_candidates


# The norm column the CronJob ships already normalised and the selector keeps: latency, for
# scores without latency_ms. Every other metric is recomputed from its raw value, so a pushed
# copy, such as a degraded run's stake-to-fees of 0.5, can't replace the selector's own.
_PRECOMPUTED_NORM_COLUMNS = frozenset({NORM_LAT_LIN_REG_COEFFICIENT})

# Latency in ms is scored on a fixed curve, the shape of the gateway's own latency score made
# steeper: 1 at 0ms, about 0.96 at 50ms, 0.52 at the midpoint and 0.04 at 500ms, and never below
# the floor once measured, so an indexer's score doesn't depend on the other candidates.
LATENCY_MIDPOINT_MS = 250
LATENCY_WIDTH_MS = 80
LATENCY_FLOOR_SCORE = 0.001

# Scores without latency_ms keep the job's own latency score, and say so in a warning logged at
# most once in this many minutes, since every selection and score read would otherwise repeat it.
LATENCY_FALLBACK_WARNING_MINUTES = 10
_LATENCY_FALLBACK_WARNINGS = LogLimit(LATENCY_FALLBACK_WARNING_MINUTES)

# Warnings about stake that every request would otherwise repeat are logged at most once in
# this many minutes: once for each indexer with no stake reading, and once for each other kind.
STAKE_WARNING_MINUTES = 10
_STAKE_WARNINGS = LogLimit(STAKE_WARNING_MINUTES)
# The most indexers 1 such warning names; those left over are named by the warnings after it.
STAKE_WARNING_NAMES = 20

# Norm columns left missing rather than scored 0 when there is nothing to score, so they count
# as 1 in the total: freshness, on a chain whose checks don't yet cover 7 days, and stake-to-fees,
# when no indexer that sets the scale has a stake reading or a ratio above the contract minimum.
_LEFT_OUT_WHEN_MISSING = frozenset({"norm_freshness", NORM_STAKE_TO_FEES})

# A normaliser takes a metric's values and, optionally, a mask of the rows whose values set its
# scale (best, worst, cutoff). Rows outside the mask are scored on that scale, clipped to [0, 1].
_Normaliser = Callable[[pd.Series, Optional[pd.Series]], Union[pd.Series, float]]


def _normalize_metrics(
    merged: pd.DataFrame,
    price_ceiling: Optional[float] = None,
    scale_rows: Optional[pd.Series] = None,
    entity_price_ceiling: Optional[float] = None,
    dips_fees: Optional[Mapping[str, float]] = None,
    members: Collection[str] = (),
    entity_count: Optional[int] = None,
    agreement_cap: Optional[float] = None,
) -> pd.DataFrame:
    """Normalise each metric to [0, 1], where 1 is best. The 2 ceilings, when given, replace the
    observed max for the 2 prices; scale_rows, when given, are the rows that set each metric's
    best and worst. A missing metric scores 0, except those in _LEFT_OUT_WHEN_MISSING, which stay
    missing; an unreadable one, such as text, always scores 0. Norm columns outside
    _PRECOMPUTED_NORM_COLUMNS are recomputed; those inside score 0 when outside [0, 1].
    """
    latency, precomputed = _latency_metric(merged)
    # (norm column, source column, normaliser), in the order the columns are added.
    metrics: list[tuple[str, str, _Normaliser]] = [
        latency,
        # higher is better
        ("norm_uptime_score", "% up_x", _normalize_uptime),
        # higher is better
        ("norm_success_rate", "average_status", _normalize_success_rate),
        (
            "norm_base_price_per_epoch",
            "base_price_per_epoch",
            lambda prices, rows: _normalize_base_price_per_epoch(prices, price_ceiling, rows),
        ),
        (
            "norm_price_per_entity",
            SEL_ENTITY_PRICE,
            lambda prices, rows: _normalize_price_per_entity(prices, entity_price_ceiling, rows),
        ),
        # higher is better
        ("norm_freshness", "freshness", _normalize_freshness),
    ]

    if merged.empty:
        for norm_col in [*(metric[0] for metric in metrics), NORM_STAKE_TO_FEES]:
            merged[norm_col] = pd.Series(dtype=float)
        return merged

    # With no row left to set the scale, scale against every row.
    if scale_rows is not None and not scale_rows.any():
        scale_rows = None

    # Worked out from stake and fees on every request, so a pushed copy is never kept.
    merged[NORM_STAKE_TO_FEES] = _score_stake_to_fees(
        merged,
        scale_rows,
        dips_fees,
        members,
        entity_count=entity_count,
        agreement_cap=agreement_cap,
    )
    for norm_col, source_col, normalize in metrics:
        if norm_col in precomputed and norm_col in merged.columns:
            merged[norm_col] = _carried_scores(merged, norm_col)
        elif source_col in merged.columns:
            merged[norm_col] = _normalize_column(merged, source_col, normalize, scale_rows)
        else:
            merged[norm_col] = np.nan

    norm_columns = [
        col
        for col in merged.columns
        if col.startswith("norm_") and col not in _LEFT_OUT_WHEN_MISSING
    ]
    merged[norm_columns] = merged[norm_columns].fillna(0)

    return merged


def _latency_metric(
    merged: pd.DataFrame,
) -> tuple[tuple[str, str, _Normaliser], frozenset[str]]:
    """The latency metric, as (norm column, source column, normaliser), and the norm columns to
    keep as pushed. latency_ms is scored on the fixed curve. Scores without it (a run without
    GeoIP, a degraded run or an older job) keep, with a warning, the job's pushed
    lat_normalized_score, or else the regression's upper bound scaled against the candidates.
    """
    if LATENCY_MS in merged.columns:
        # No row sets a scale here, as no indexer's score depends on another's.
        curve = (NORM_LAT_LIN_REG_COEFFICIENT, LATENCY_MS, lambda ms, _rows: _score_latency_ms(ms))
        return curve, _PRECOMPUTED_NORM_COLUMNS - {NORM_LAT_LIN_REG_COEFFICIENT}
    held = _LATENCY_FALLBACK_WARNINGS.allow(LATENCY_MS, _current_minute())
    if held is not None:
        logger.warning(
            "The loaded scores have no %s, so latency is scored from the job's pushed "
            "lat_normalized_score, scaled across every indexer the job measured, instead of on "
            "the fixed curve. Check the score job's last run: one without GeoIP or a degraded "
            "run measures no latency in ms, and nor does a job older than the field. Logged at "
            "most once every %d minutes, with %d held back since the last",
            LATENCY_MS,
            LATENCY_FALLBACK_WARNING_MINUTES,
            held,
        )
    pool_scaled = (NORM_LAT_LIN_REG_COEFFICIENT, SEL_LATENCY_CI, _normalize_latency)
    return pool_scaled, _PRECOMPUTED_NORM_COLUMNS


def _current_minute() -> int:
    """The wall clock as a minute counted from the Unix epoch."""
    return int(time.time() // 60)


def _normalize_column(
    merged: pd.DataFrame,
    column: str,
    normalize: _Normaliser,
    scale_rows: Optional[pd.Series] = None,
) -> pd.Series:
    """Normalise one metric column after reading it as numbers. An unreadable value scores 0
    and is left out of the normalisation, so it cannot move any other indexer's score.
    """
    numbers, unreadable = read_metric(merged, column)
    readable = ~unreadable.to_numpy()
    rows = None if scale_rows is None else scale_rows[readable]
    # With every row that sets the scale unreadable, scale against the readable rows.
    if rows is not None and not rows.any():
        rows = None
    scores = np.zeros(len(merged))
    scores[readable] = normalize(numbers[readable], rows)
    return pd.Series(scores, index=merged.index)


def _carried_scores(merged: pd.DataFrame, column: str) -> pd.Series:
    """Read a norm_ column the input already carries. A value that is not a finite number in
    [0, 1] scores 0, so a corrupt pushed score cannot outrank every other indexer.
    """
    numbers, unreadable = read_metric(merged, column)
    outside = numbers.notna() & ~numbers.between(0, 1)
    if outside.any():
        _warn_scored_as_zero(merged, column, outside, "fall outside [0, 1]")
    return numbers.mask(unreadable | outside, 0.0)


def read_metric(merged: pd.DataFrame, column: str) -> tuple[pd.Series, pd.Series]:
    """Return (numbers, unreadable) for a metric column read as floats.

    None and NaN stay NaN, as missing. Any other value that does not read as a
    number, such as text, also becomes NaN and is flagged in ``unreadable``.
    """
    values = merged[column]
    numbers = _as_numbers(values)
    unreadable = values.notna() & numbers.isna()
    if unreadable.any():
        _warn_scored_as_zero(merged, column, unreadable, "do not read as numbers")
    return numbers, unreadable


def _as_numbers(values: pd.Series) -> pd.Series:
    """The values as floats, NaN for one that is missing or does not read as a number."""
    if pd.api.types.is_numeric_dtype(values):
        return values.astype(float)
    return values.map(_float_or_nan).astype(float)


def _float_or_nan(value: Any) -> float:
    try:
        return float(value)
    except (TypeError, ValueError, OverflowError):
        return float("nan")


def _warn_scored_as_zero(merged: pd.DataFrame, column: str, rows: pd.Series, why: str) -> None:
    """Log the indexers whose ``column`` value scores 0 because of ``why``."""
    indexers = merged.loc[rows, "indexer"].tolist() if "indexer" in merged.columns else []
    examples = merged.loc[rows, column].head(3).tolist()
    logger.warning(
        "scoring %d %r value(s) as 0 because they %s: indexers=%.300s examples=%.200r",
        int(rows.sum()),
        column,
        why,
        indexers,
        examples,
    )


def _scale_values(values: pd.Series, scale_rows: Optional[pd.Series]) -> pd.Series:
    """The values that set a metric's scale: only scale_rows when given, otherwise all."""
    return values if scale_rows is None else values[scale_rows]


def _normalize_latency(latency: pd.Series, scale_rows: Optional[pd.Series] = None) -> pd.Series:
    """Normalise the latency linear regression score. A missing latency scores 0, the worst."""
    # lower is better
    return (1 - _normalize_generic(latency, scale_rows)).mask(latency.isna(), 0.0)


def _score_latency_ms(latency_ms: pd.Series) -> pd.Series:
    """Score each latency in ms on the fixed curve, (1 + e^(-midpoint / width)) / (1 +
    e^((ms - midpoint) / width)), held to [floor, 1]. A latency that is missing or not finite
    scores 0.
    """
    ms = latency_ms.astype(float)
    finite = pd.Series(np.isfinite(ms), index=ms.index)
    steps = (ms.where(finite, 0.0) - LATENCY_MIDPOINT_MS) / LATENCY_WIDTH_MS
    at_0ms = 1 + np.exp(-LATENCY_MIDPOINT_MS / LATENCY_WIDTH_MS)
    # at_0ms / (1 + e^steps), written so a huge latency gives 0 rather than overflowing.
    curve = at_0ms * np.exp(-np.logaddexp(0.0, steps))
    return cast(pd.Series, curve.clip(LATENCY_FLOOR_SCORE, 1.0).where(finite, 0.0))


def _score_stake_to_fees(
    merged: pd.DataFrame,
    scale_rows: Optional[pd.Series] = None,
    dips_fees: Optional[Mapping[str, float]] = None,
    members: Collection[str] = (),
    entity_count: Optional[int] = None,
    agreement_cap: Optional[float] = None,
) -> pd.Series:
    """Each row's stake-to-fees score: its stake over its fees for 28 days (see _fees_counted),
    placed on a log scale from the contract minimum to the best ratio (see _score_ratios). An
    indexer with no stake reading scores 0, with a warning. When no row that sets the scale has
    a stake reading, or none has a ratio above the minimum, every row is NaN: the factor is
    left out and counts as 1 (see _score_factors), with a warning saying which.
    """
    stake = _stake_readings(merged)
    sets_scale = pd.Series(True, index=merged.index) if scale_rows is None else scale_rows
    left_out = pd.Series(np.nan, index=merged.index)
    if not stake[sets_scale].notna().any():
        if sets_scale.any():
            _warn_about_leaving_stake_to_fees_out("no_stake", _NO_STAKE_READING)
        return left_out
    minimum = _minimum_to_score_from(merged)
    own_fees = _own_agreement_fees(merged, entity_count, agreement_cap)
    held, is_member = _held_and_members(merged, dips_fees or {}, members)
    fees = _fees_counted(merged, own_fees, held, is_member, stake.notna())
    ratios = _stake_to_fees_ratios(stake, fees)
    # The best ratio counts this agreement at the dearest fee among the rows that set the
    # scale, so a row asking less still scores higher but cannot push the others down.
    dearest = float(own_fees[sets_scale].max())
    this_agreement = _this_agreements_part(own_fees, held, is_member)
    at_dearest = _stake_to_fees_ratios(
        stake, fees - this_agreement + this_agreement.clip(lower=dearest)
    )
    best = float(ratios[sets_scale].max())
    if not best > minimum:
        why = _no_ratio_above_minimum(best, minimum)
        _warn_about_leaving_stake_to_fees_out("best_ratio", why)
        return left_out
    _warn_about_missing_stake(merged, stake.isna())
    return _score_ratios(ratios, sets_scale, minimum, at_dearest).mask(stake.isna(), 0.0)


def contract_minimum_ratio(scores: pd.DataFrame) -> Optional[float]:
    """The contract minimum stake-to-fees ratio the scores carry: the largest number above 0 in
    any row, as every row 1 run reads stake for carries the same. None when no row has one.
    """
    if CONTRACT_MINIMUM_RATIO not in scores.columns:
        return None
    ratios = _as_numbers(scores[CONTRACT_MINIMUM_RATIO])
    usable = ratios[np.isfinite(ratios) & (ratios > 0)]
    return float(usable.max()) if not usable.empty else None


def _minimum_to_score_from(merged: pd.DataFrame) -> float:
    """The contract minimum the scores carry, or FALLBACK_CONTRACT_MINIMUM_RATIO with a warning
    at most once in STAKE_WARNING_MINUTES when they carry none.
    """
    minimum = contract_minimum_ratio(merged)
    if minimum is not None:
        return minimum
    held_back = _STAKE_WARNINGS.allow("no_minimum", _current_minute())
    if held_back is not None:
        logger.warning(
            "The loaded scores carry no usable contract minimum stake-to-fees ratio, as from a "
            "score job older than the field, so stake-to-fees is scored from %d. Logged at most "
            "once every %d minutes, with %d held back since the last",
            FALLBACK_CONTRACT_MINIMUM_RATIO,
            STAKE_WARNING_MINUTES,
            held_back,
        )
    return float(FALLBACK_CONTRACT_MINIMUM_RATIO)


def _stake_readings(merged: pd.DataFrame) -> pd.Series:
    """Each row's stake in GRT, from the wei the score job pushes, NaN where the scores hold no
    reading of it: the value is absent, is not a finite number, or is a 0 the job never read.
    The job gives every stake it reads a read time, and its fallback run, which reads none,
    sends 0 without one. Scores from before read times have no such column, so a 0 in them
    counts as a reading.
    """
    column = _stake_column(merged)
    if column is None:
        return pd.Series(np.nan, index=merged.index)
    stake = _as_numbers(merged[column]) / WEI_PER_GRT
    stake = stake.where(np.isfinite(stake))
    if STAKE_READ_AT in merged.columns:
        stake = stake.mask((stake == 0) & merged[STAKE_READ_AT].isna())
    return stake


def _stake_column(scores: pd.DataFrame) -> Optional[str]:
    """The column the scores hold counted stake in: COUNTED_STAKE, else its old name, which is
    all scores pushed before the rename have, else None.
    """
    for column in (COUNTED_STAKE, LAST_KNOWN_SLASHABLE_STAKE):
        if column in scores.columns:
            return column
    return None


def holds_stake_reading(scores: pd.DataFrame) -> bool:
    """Whether the scores hold a stake reading for at least 1 indexer (see _stake_readings)."""
    return bool(_stake_readings(scores).notna().any())


# The 2 reasons stake-to-fees is left out of a scoring, as its warning gives them.
_NO_STAKE_READING = (
    "no indexer that sets the scale has a stake reading. Check the score job's last run: one "
    "that could not read stake, or its fallback run, sends none."
)


def _no_ratio_above_minimum(best: float, minimum: float) -> str:
    return (
        f"the best stake-to-fees ratio among the indexers that set the scale is {best:.4g}, "
        f"not above the contract minimum stake-to-fees ratio of {minimum:.4g}, so it can tell "
        "no candidate apart."
    )


def _warn_about_leaving_stake_to_fees_out(reason: str, why: str) -> None:
    """Warn that stake-to-fees is left out of a scoring and why, at most once for each reason
    in STAKE_WARNING_MINUTES. Every selection and score read would otherwise repeat it for as
    long as the cause lasts.
    """
    held_back = _STAKE_WARNINGS.allow(f"left_out:{reason}", _current_minute())
    if held_back is None:
        return
    logger.warning(
        "Stake-to-fees is left out of scoring: %s Every candidate counts as 1 on it and is "
        "ranked on the other 4 factors. Logged at most once every %d minutes, with %d held "
        "back since the last",
        why,
        STAKE_WARNING_MINUTES,
        held_back,
    )


def _warn_about_missing_stake(merged: pd.DataFrame, missing: pd.Series) -> None:
    """Name the indexers that score 0 on stake-to-fees for want of a stake reading: each at
    most once in STAKE_WARNING_MINUTES, and at most STAKE_WARNING_NAMES of them in 1 line.
    """
    if not missing.any() or "indexer" not in merged.columns:
        return
    now = _current_minute()
    named: list[str] = []
    for indexer in merged.loc[missing, "indexer"]:
        if len(named) == STAKE_WARNING_NAMES:
            break
        if _STAKE_WARNINGS.allow(f"no_stake:{indexer}", now) is not None:
            named.append(str(indexer))
    if named:
        logger.warning(
            "Scoring %d indexer(s) 0 on stake-to-fees, as the loaded scores hold no stake "
            "reading for them. Each is named at most once every %d minutes: %s",
            len(named),
            STAKE_WARNING_MINUTES,
            ", ".join(named),
        )


def _own_agreement_fees(
    merged: pd.DataFrame, entity_count: Optional[int], agreement_cap: Optional[float]
) -> pd.Series:
    """Each row's fee for this agreement over the 28 days fees are counted for, at its own
    prices, which are what dipper offers it: its base price plus its per-entity price times the
    deployment's latest entity count, held to the agreement cap as the contract holds each
    payment. With no entity count only the base price counts, and with no cap nothing holds it.
    """
    per_30_days = _price_or_0(merged, SEL_BASE_PRICE)
    if entity_count is not None:
        per_entity = _price_or_0(merged, SEL_ENTITY_PRICE)
        per_30_days = per_30_days + per_entity * (entity_count / ENTITIES_PER_ENTITY_PRICE)
    if agreement_cap is not None:
        per_30_days = per_30_days.clip(upper=agreement_cap)
    return per_30_days * QUERY_FEE_WINDOW_DAYS / PRICE_PERIOD_DAYS


def _price_or_0(merged: pd.DataFrame, column: str) -> pd.Series:
    """Each row's price in column, 0 where it is missing or not a finite number of 0 or more,
    as the price score reads a base price. Selection drops a row whose per-entity price is
    unreadable before it scores."""
    if column not in merged.columns:
        return pd.Series(0.0, index=merged.index)
    prices = _as_numbers(merged[column])
    return prices.where(np.isfinite(prices) & (prices >= 0), 0.0)


def _held_and_members(
    merged: pd.DataFrame, dips_fees: Mapping[str, float], members: Collection[str]
) -> tuple[pd.Series, pd.Series]:
    """Each row's DIPs fees dipper holds for it (dips_fees, 0 for an indexer it doesn't name),
    and whether it is in the deployment's group."""
    if "indexer" in merged.columns:
        indexers = merged["indexer"]
    else:
        indexers = pd.Series(None, index=merged.index, dtype=object)
    held = indexers.map(dict(dips_fees)).astype(float).fillna(0.0)
    return held, indexers.isin(list(members))


def _fees_counted(
    merged: pd.DataFrame,
    own_fees: pd.Series,
    held: pd.Series,
    is_member: pd.Series,
    has_stake: pd.Series,
) -> pd.Series:
    """Each row's fees for 28 days, the bottom of its stake-to-fees ratio: its query fees, the
    DIPs fees dipper holds for it and, outside the deployment's group, its own fee for this
    agreement. Dipper's figure for a member already holds this agreement at the price it is
    paid, so nothing is added for a member.
    """
    return _query_fees(merged, has_stake) + held + own_fees.mask(is_member, 0.0)


def _this_agreements_part(own_fees: pd.Series, held: pd.Series, is_member: pd.Series) -> pd.Series:
    """The part of each row's fees taken to be this agreement: its own fee outside the group.
    Inside it, dipper's figure holds the agreement at the price it is paid, which can differ
    from what it asks today, so no more of that figure than its own fee."""
    return own_fees.where(~is_member, held.clip(upper=own_fees))


def _query_fees(merged: pd.DataFrame, has_stake: pd.Series) -> pd.Series:
    """Each row's query fees over the job's 28-day window. Fees that are missing, or not a
    finite number of 0 or more, count as 0, with a warning when the indexer has a stake
    reading, since the job sends fees with every stake it reads.
    """
    if TOTAL_QUERY_FEES in merged.columns:
        fees = _as_numbers(merged[TOTAL_QUERY_FEES])
    else:
        fees = pd.Series(np.nan, index=merged.index)
    usable = np.isfinite(fees) & (fees >= 0)
    unread = int((has_stake & ~usable).sum())
    held_back = _STAKE_WARNINGS.allow("query_fees", _current_minute()) if unread else None
    if held_back is not None:
        logger.warning(
            "%d indexer(s) with a stake reading have no readable query fees in the loaded "
            "scores, so their stake-to-fees counts those fees as 0. Logged at most once every "
            "%d minutes, with %d held back since the last",
            unread,
            STAKE_WARNING_MINUTES,
            held_back,
        )
    return fees.where(usable, 0.0)


def _stake_to_fees_ratios(stake: pd.Series, fees: pd.Series) -> pd.Series:
    """Each row's stake-to-fees ratio, NaN without a stake reading. With no fees at all, the
    ratio of a stake above 0 is infinite and that of no stake is 0.
    """
    ratios = stake / fees.where(fees > 0)
    no_fees = fees <= 0
    return ratios.mask(no_fees & (stake > 0), np.inf).mask(no_fees & (stake <= 0), 0.0)


def _score_ratios(
    ratios: pd.Series,
    sets_scale: pd.Series,
    minimum: float,
    scale_ratios: Optional[pd.Series] = None,
) -> pd.Series:
    """Score each stake-to-fees ratio as log(ratio / minimum) / log(best / minimum), held to
    [0, 1]: 0 at the contract minimum or below, 1 at the best or above. The best comes from
    scale_ratios (see _best_ratio), or from ratios when they are not given or their best is not
    above the minimum. An infinite ratio always scores 1, and beside one a best at or below the
    minimum scores every finite ratio 0. A missing ratio is the caller's to score.
    """
    best = math.nan if scale_ratios is None else _best_ratio(scale_ratios, sets_scale)
    if not best > minimum:
        best = _best_ratio(ratios, sets_scale)
    if best > minimum:
        steps = np.log(ratios.clip(lower=minimum) / minimum) / math.log(best / minimum)
        return cast(pd.Series, steps.clip(upper=1.0))
    return pd.Series(0.0, index=ratios.index).mask(ratios == np.inf, 1.0)


def _best_ratio(ratios: pd.Series, sets_scale: pd.Series) -> float:
    """The highest finite ratio among the rows that set the scale, or among all rows when none
    of theirs is finite, NaN when no ratio is finite."""
    finite = pd.Series(np.isfinite(ratios), index=ratios.index)
    scale = ratios[finite & sets_scale]
    if scale.empty:
        scale = ratios[finite]
    return float(scale.max()) if not scale.empty else math.nan


def _normalize_base_price_per_epoch(
    base_price_per_epoch: pd.Series,
    price_ceiling: Optional[float],
    scale_rows: Optional[pd.Series] = None,
) -> Union[pd.Series, float]:
    """Normalize base price per epoch (lower is better).

    When price_ceiling is provided, use it instead of the observed max
    so outlier prices cannot compress differentiation among others.
    """
    prices = pd.to_numeric(base_price_per_epoch, errors="coerce").fillna(0.0).clip(lower=0)
    scale = _scale_values(prices, scale_rows)
    ceiling = price_ceiling if price_ceiling is not None and price_ceiling > 0 else scale.max()
    if ceiling > 0 and ceiling > scale.min():
        return (1 - (prices / ceiling)).clip(lower=0)
    return 0.5


def _normalize_price_per_entity(
    price_per_entity: pd.Series,
    entity_price_ceiling: Optional[float] = None,
    scale_rows: Optional[pd.Series] = None,
) -> pd.Series:
    """Normalize price per entity (lower is better): 1 - price / ceiling with the payer's ceiling
    above 0, else against the observed max. The service turns a missing price into 0 before
    this, so a value that is not a finite number >= 0 is unreadable and gets 0, the worst score.
    """
    prices = pd.to_numeric(price_per_entity, errors="coerce").astype(float)
    prices = prices.where(np.isfinite(prices) & (prices >= 0))
    if entity_price_ceiling is not None and entity_price_ceiling > 0:
        against_ceiling = (1 - prices / entity_price_ceiling).clip(0, 1)
        return cast(pd.Series, against_ceiling.where(prices.notna(), 0.0))
    scale = _scale_values(prices, scale_rows)
    ceiling = scale.max()
    if ceiling > 0 and ceiling > scale.min():
        scores = cast(pd.Series, (1 - (prices / ceiling)).clip(lower=0))
    else:
        scores = pd.Series(0.5, index=prices.index)
    return scores.where(prices.notna(), 0.0)


def _normalize_generic(series: pd.Series, scale_rows: Optional[pd.Series] = None) -> pd.Series:
    """Min-max normalise a Series to [0, 1].

    NaN and division-by-zero (a constant series, where max == min) both fill
    to 0.
    """
    scale = _scale_values(series, scale_rows)
    min_val = scale.min()
    max_val = scale.max()

    # Normalize to between 0 and 1 range, clipping rows that fall outside the scale.
    normalized = ((series - min_val) / (max_val - min_val)).clip(0, 1)

    # Handle any potential NaN values
    normalized = normalized.fillna(0)

    return cast(pd.Series, normalized)


def _normalize_uptime(
    uptime_percent: pd.Series, _scale_rows: Optional[pd.Series] = None
) -> pd.Series:
    """Score uptime on the indexer's own share of time up; ``% up_x`` holds it times 100."""
    return _normalize_share(uptime_percent / 100)


def _normalize_success_rate(
    success_rate: pd.Series, _scale_rows: Optional[pd.Series] = None
) -> pd.Series:
    """Score success rate, already a share from 0 to 1, on the indexer's own share."""
    return _normalize_share(success_rate)


def _normalize_share(share: pd.Series) -> pd.Series:
    """A share scored on its own, with no reference to the other candidates: clipped to [0, 1]
    and shaped by shaped_share, so 0.9 scores about 0.53 and 0.8 about 0.26. A missing value
    scores 0.
    """
    return shaped_share(share.clip(0, 1)).fillna(0.0)


def _normalize_freshness(
    freshness: pd.Series, _scale_rows: Optional[pd.Series] = None
) -> pd.Series:
    """Freshness arrives already scored on the indexer's own share of checks passed (see
    freshness.freshness_score), so it is only clipped to [0, 1]. NaN, for a chain where
    freshness isn't weighed yet, stays NaN.
    """
    return freshness.clip(0, 1)


def _score_factors(df: pd.DataFrame) -> pd.DataFrame:
    """Each row's 5 factors, whose product is its total, from its norm_ columns: uptime, 0 when
    missing; freshness and stake-to-fees, 1 when missing, as when they are left out; and
    quality and value, each the weighted average of its parts present. _normalize_metrics gives
    every part, so one is only missing from a table built without it; it then drops out and the
    rest are rescaled, with a warning. Raises ValueError if a row has no part of either.
    """
    return pd.DataFrame(
        {
            "uptime": _norm_column(df, "uptime_score").fillna(0.0),
            "freshness": _norm_column(df, "freshness").fillna(1.0),
            "quality": _weighted_average(df, QUALITY_WEIGHTS),
            "value": _weighted_average(df, VALUE_WEIGHTS),
            "stake_to_fees": _norm_column(df, "stake_to_fees").fillna(1.0),
        },
        index=df.index,
    )


def _calculate_scores(df: pd.DataFrame) -> pd.Series:
    """Each row's total, the product of its 5 factors (see _score_factors)."""
    return _score_factors(df).prod(axis=1)


def _norm_column(df: pd.DataFrame, metric: str) -> pd.Series:
    """The norm_ column for ``metric`` as floats, or NaN with a warning when it is missing."""
    column = f"norm_{metric}"
    if column not in df.columns:
        logger.warning("Missing column in input data: %s", column)
        return pd.Series(np.nan, index=df.index)
    return df[column].astype(float)


def _weighted_average(df: pd.DataFrame, weights: Mapping[str, float]) -> pd.Series:
    """Weighted average of each row's present parts by ``weights``.
    NaN cells drop out of both the numerator and the per-row weight total, so each row
    renormalises over the parts it has. Both sums add their terms in the same order, so parts
    within [0, 1] cannot round to an average above 1. Raises ValueError if a row has no part.
    """
    parts = list(weights.items())
    matrix = np.column_stack(
        [_norm_column(df, metric).to_numpy(dtype=float) for metric, _ in parts]
    )
    weight_vector = np.array([weight for _, weight in parts], dtype=float)
    present = ~np.isnan(matrix)
    weighted_sum = (np.where(present, matrix, 0.0) * weight_vector).sum(axis=1)
    weight_total = (present * weight_vector).sum(axis=1)  # weights of the parts each row has

    if (weight_total == 0).any():
        logger.error("A row has none of the parts %s", [metric for metric, _ in parts])
        raise ValueError("Total weight cannot be 0.")

    return pd.Series(weighted_sum / weight_total, index=df.index)
