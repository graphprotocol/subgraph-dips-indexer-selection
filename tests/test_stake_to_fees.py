"""Stake-to-fees is the 5th factor of an indexer's total, scored on its own formula.

The stake-to-fees ratio is an indexer's stake over the fees it is paid in 28 days: its query
fees, the DIPs fees dipper holds for it, and, outside the deployment's group, its own fee for
this agreement: its base price plus its per-entity price for the deployment's latest entity
count, held to the agreement cap and turned from 30 days into 28. The score is 0 at the
contract minimum stake-to-fees ratio and 1 at the best ratio among the indexers the request can
keep or pick, on a log scale between them. The best ratio counts this agreement at the dearest
fee among them, so a tiny price can't push the others down. An indexer with no stake reading
scores 0, unless no indexer that sets the scale has one: the factor is then left out and counts
as 1, so selection carries on with the other 4. It is left out too when none of them has a
ratio above the contract minimum.
"""

import logging
import math
from collections.abc import Callable, Iterator
from datetime import datetime, timezone
from typing import Any, Optional

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from iisa import iisa_http_endpoints as endpoints
from iisa import indexer_selection, score_loader
from iisa.iisa_http_endpoints import IISAState, Settings, app
from iisa.indexer_selection import (
    SCORE_FACTORS,
    STAKE_WARNING_NAMES,
    DeploymentId,
    IndexerId,
    IndexerSelector,
    _normalize_metrics,
    _score_factors,
)
from iisa.selection_record import LOG_PREFIX

# Every indexer asks 300 GRT per 30 days unless a test says otherwise, so its fee for this
# agreement is 280 GRT over 28 days. The payer's ceiling is 300 too.
PRICE = 300.0
FEE = 280.0
CEILING = 300.0
NAMES = "ABCDEFGH"
STAKE_TO_FEES = "norm_stake_to_fees"
# SubgraphService's stake-to-fees ratio, which the score job sends with every row it read stake for.
MINIMUM = "contract_minimum_stake_to_fees_ratio"
# The score job pushes stake in wei, 10^18 to 1 GRT, and fees in GRT.
WEI = 10**18


def _in_wei(grt: Any) -> Any:
    """A stake of so many GRT as the score job pushes it; what is not a number stays as it is."""
    return grt * WEI if isinstance(grt, (int, float)) else grt


def _table(stake: list[Any], query_fees: list[Any], **columns: Any) -> pd.DataFrame:
    """1 row per indexer, named A, B, C and so on, with its 28-day query fees, its base price,
    300 unless given, and its stake, which is given in GRT and held in wei, as the job pushes it."""
    table = pd.DataFrame(
        {
            "indexer": list(NAMES[: len(stake)]),
            "total_query_fees": query_fees,
            MINIMUM: 10.0,
            "base_price_per_epoch": PRICE,
            **columns,
        }
    )
    table["counted_stake"] = pd.Series([_in_wei(s) for s in stake], dtype=object)
    return table


def _scores(table: pd.DataFrame, **terms: Any) -> list[float]:
    """Each row's stake-to-fees score."""
    return _normalize_metrics(table, **terms)[STAKE_TO_FEES].tolist()


def _stake_messages(caplog: pytest.LogCaptureFixture, level: int = logging.WARNING) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno == level and "stake" in record.getMessage()
    ]


class TestTheStakeColumn:
    """The job pushes counted stake as counted_stake, and an earlier job as
    last_known_slashable_stake, which the service still reads from scores without the new name."""

    def test_scores_an_earlier_job_pushed_are_read_by_the_other_name(self):
        table = _table([100_000.0, 1_000_000.0], [720.0, 720.0])
        earlier = table.rename(columns={"counted_stake": "last_known_slashable_stake"})

        assert _scores(earlier) == pytest.approx([0.5, 1.0])

    def test_counted_stake_is_read_when_both_names_are_pushed(self):
        table = _table([100_000.0, 1_000_000.0], [720.0, 720.0])
        table["last_known_slashable_stake"] = pd.Series([_in_wei(1e9), 0.0], dtype=object)

        assert _scores(table) == pytest.approx([0.5, 1.0])


class TestTheContractMinimum:
    """The score job sends SubgraphService's stake-to-fees ratio with the scores, and the log
    scale starts there. Scores without a usable one are scored from 10, with a warning."""

    def test_the_log_scale_starts_at_the_minimum_the_scores_carry(self):
        """Ratios of 100 and 1,000 above a minimum of 10^1.5: 100 is a third of the way up."""
        table = _table([100_000.0, 1_000_000.0], [720.0, 720.0], **{MINIMUM: 10**1.5})

        assert _scores(table) == pytest.approx([1 / 3, 1.0])

    def test_the_factor_is_left_out_when_no_ratio_beats_the_minimum_the_scores_carry(self, caplog):
        table = _table([100_000.0, 1_000_000.0], [720.0, 720.0], **{MINIMUM: 2_000.0})

        with caplog.at_level(logging.WARNING):
            scores = _scores(table)

        assert all(math.isnan(score) for score in scores)
        (warning,) = _left_out_warnings(caplog)
        assert "is 1000, not above the contract minimum stake-to-fees ratio of 2000" in warning

    @pytest.mark.parametrize(
        "minimum",
        [None, math.nan, 0.0, -10.0, "twenty"],
        ids=["null", "nan", "0", "below-0", "text"],
    )
    def test_scores_without_a_usable_minimum_are_scored_from_10(self, minimum, caplog):
        table = _table([100_000.0, 1_000_000.0], [720.0, 720.0], **{MINIMUM: minimum})

        with caplog.at_level(logging.WARNING):
            assert _scores(table) == pytest.approx([0.5, 1.0])

        (warning,) = [m for m in _stake_messages(caplog) if "no usable contract minimum" in m]
        assert "scored from 10" in warning

    def test_scores_from_a_job_older_than_the_minimum_are_scored_from_10(self, caplog):
        table = _table([100_000.0, 1_000_000.0], [720.0, 720.0]).drop(columns=MINIMUM)

        with caplog.at_level(logging.WARNING):
            assert _scores(table) == pytest.approx([0.5, 1.0])

        assert any("no usable contract minimum" in m for m in _stake_messages(caplog))

    def test_no_minimum_is_needed_when_no_indexer_has_a_stake_reading(self, caplog):
        table = _table([None, None], [720.0, 720.0], **{MINIMUM: None})

        with caplog.at_level(logging.WARNING):
            _scores(table)

        assert not any("no usable contract minimum" in m for m in _stake_messages(caplog))

    def test_10_is_the_fallback(self):
        assert indexer_selection.FALLBACK_CONTRACT_MINIMUM_RATIO == 10


class TestTheFormula:
    def test_known_numbers(self):
        """Each indexer has 720 of query fees but B, so with this agreement's 280 the fees are
        1,000, 10,000, 1,000 and 1,000 and the ratios 100, 10, 1,000 and 31.6. On a log scale
        from the minimum of 10 to the best of 1,000, those sit at a half, 0, 1 and a quarter.
        """
        table = _table([100_000.0, 100_000.0, 1_000_000.0, 10**4.5], [720.0, 9_720.0, 720.0, 720.0])

        assert _scores(table) == pytest.approx([0.5, 0.0, 1.0, 0.25])

    def test_the_best_scores_1_and_the_lowest_is_not_forced_to_0(self):
        """Ratios of 100 and 1,000: a straight line from lowest to highest gave the lower one 0."""
        table = _table([100_000.0, 1_000_000.0], [720.0, 720.0])

        assert _scores(table) == pytest.approx([0.5, 1.0])

    @pytest.mark.parametrize("stake", [10_000.0, 5_000.0, 0.0], ids=["at", "below", "no-stake"])
    def test_a_ratio_at_or_below_the_contract_minimum_scores_0(self, stake):
        """A's fees are 1,000, so 10,000 of stake puts it exactly at the minimum ratio of 10."""
        table = _table([stake, 1_000_000.0], [720.0, 720.0])

        assert _scores(table) == pytest.approx([0.0, 1.0])

    @pytest.mark.parametrize(("best_stake", "best"), [(10_000.0, "10"), (8_000.0, "8")])
    def test_the_factor_is_left_out_when_no_ratio_is_above_the_minimum(
        self, best_stake, best, caplog
    ):
        """Fees are 1,000 each, so the best ratio is 10 or 8 and the factor can tell nobody
        apart. Scoring everyone 0 on it would total everyone 0."""
        table = _table([best_stake, 5_000.0], [720.0, 720.0])

        with caplog.at_level(logging.WARNING):
            scored = _normalize_metrics(table, price_ceiling=CEILING)

        assert scored[STAKE_TO_FEES].isna().all()
        assert _score_factors(_whole(scored))["stake_to_fees"].tolist() == [1.0, 1.0]
        (warning,) = _left_out_warnings(caplog)
        assert f"is {best}, not above the contract minimum stake-to-fees ratio of 10" in warning
        assert "stake reading" not in warning

    def test_only_the_indexers_that_set_the_scale_can_keep_the_factor_in(self):
        """C's ratio of 1,000 is above the minimum, but C can't be picked, and A's 8 and B's
        5 are not."""
        table = _table([8_000.0, 5_000.0, 1_000_000.0], [720.0, 720.0, 720.0])
        sets_scale = pd.Series([True, True, False])

        scored = _normalize_metrics(table, price_ceiling=CEILING, scale_rows=sets_scale)

        assert scored[STAKE_TO_FEES].isna().all()

    def test_a_ratio_without_limit_counts_as_above_the_minimum(self, caplog):
        """A has no fees at all, so its ratio has no limit: it scores 1 and the factor stays
        in, while B's ratio of 5 scores 0."""
        table = _table([100.0, 5_000.0], [0.0, 1_000.0], base_price_per_epoch=0.0)

        with caplog.at_level(logging.WARNING):
            scores = _scores(table)

        assert scores == [1.0, 0.0]
        assert _stake_messages(caplog) == []

    def test_that_warning_is_not_repeated_on_the_next_request(self, caplog):
        with caplog.at_level(logging.WARNING):
            _scores(_table([8_000.0, 5_000.0], [720.0, 720.0]))
            _scores(_table([8_000.0, 5_000.0], [720.0, 720.0]))

        assert len(_left_out_warnings(caplog)) == 1

    def test_each_reason_for_leaving_it_out_has_its_own_warning(self, caplog):
        with caplog.at_level(logging.WARNING):
            _scores(_table([None, None], [720.0, 720.0]))
            _scores(_table([8_000.0, 5_000.0], [720.0, 720.0]))

        no_reading, no_ratio = _left_out_warnings(caplog)
        assert "stake reading" in no_reading and "best stake-to-fees ratio" not in no_reading
        assert "best stake-to-fees ratio" in no_ratio and "stake reading" not in no_ratio


class TestStakeIsPushedInWei:
    """The score job pushes stake in wei, 10^18 to 1 GRT, beside fees in GRT. The ratio is of
    GRT to GRT, so it can be held against the contract minimum stake-to-fees ratio."""

    def test_a_mainnet_indexers_ratio_is_about_141(self):
        """A is a real row: 280,814 GRT of stake over 1,991 GRT of query fees, and no other
        fees. B has 100 times the stake, so its ratio is the best, 100 times A's."""
        table = pd.DataFrame(
            {
                "indexer": ["A", "B"],
                "total_query_fees": [1991.0860069795, 1991.0860069795],
                "counted_stake": [2.808143428e23, 2.808143428e25],
            }
        )
        ratio = 280_814.3428 / 1991.0860069795

        a, b = _scores(table)

        assert ratio == pytest.approx(141.04, abs=0.01)
        assert b == 1.0
        assert a == pytest.approx(math.log(ratio / 10) / math.log(100 * ratio / 10))

    def test_5_grt_of_stake_over_1_grt_of_fees_is_under_the_minimum(self):
        table = pd.DataFrame(
            {
                "indexer": ["A", "B"],
                "total_query_fees": [1.0, 1.0],
                "counted_stake": [5e18, 1e24],
            }
        )

        assert _scores(table) == [0.0, 1.0]


class TestFeesCounted:
    def test_a_lower_price_raises_a_challengers_score(self):
        """A's fee for this agreement is its own price over 28 days: 280 when it asks 300, for
        fees of 1,000 and a ratio of 100, and nothing when it asks nothing, for fees of 720."""

        def scores(price_of_a: float) -> list[float]:
            table = _table(
                [100_000.0, 400_000.0, 1_000_000.0],
                [720.0, 720.0, 720.0],
                base_price_per_epoch=[price_of_a, PRICE, PRICE],
            )
            return _scores(table)

        dear, cheap = scores(PRICE), scores(0.0)

        assert dear == pytest.approx([0.5, math.log(40) / math.log(100), 1])
        assert cheap[0] == pytest.approx(math.log(100_000 / 720 / 10) / math.log(100))
        assert cheap[1:] == dear[1:]

    def test_no_fees_and_1_wei_of_fees_score_the_same(self):
        """Both are paid this agreement's fee, so 1 wei more can't move the score. With no
        fees at all an indexer used to score 1 whatever its stake."""
        table = _table([50_000.0, 50_000.0, 1_000_000.0], [0.0, 1e-18, 720.0])

        without, with_1_wei, _ = _scores(table)

        assert without == pytest.approx(with_1_wei)
        assert without == pytest.approx(math.log(50_000 / FEE / 10) / math.log(100))

    def test_the_dips_fees_dipper_holds_are_added(self):
        """A's 9,000 of DIPs fees bring its fees to 10,000 and its ratio down to the minimum."""
        table = _table([100_000.0, 100_000.0, 1_000_000.0], [720.0, 720.0, 720.0])

        assert _scores(table, dips_fees={"A": 9_000.0}) == pytest.approx([0.0, 0.5, 1.0])

    def test_an_indexer_with_no_fees_at_all_scores_1(self):
        """Only possible when it asks nothing for this agreement. A's ratio is infinite, so the
        best ratio for the others is C's 1,000, the highest that is finite."""
        table = _table(
            [100.0, 100_000.0, 1_000_000.0], [0.0, 1_000.0, 1_000.0], base_price_per_epoch=0.0
        )

        assert _scores(table) == pytest.approx([1.0, 0.5, 1.0])

    def test_no_stake_scores_0_even_with_no_fees(self):
        table = _table(
            [0.0, 100_000.0, 1_000_000.0], [0.0, 1_000.0, 1_000.0], base_price_per_epoch=0.0
        )

        assert _scores(table) == pytest.approx([0.0, 0.5, 1.0])


class TestTheEntityPart:
    """With the deployment's latest entity count, a challenger's fee for this agreement adds its
    per-entity price for those entities, and the agreement cap holds the whole fee."""

    @staticmethod
    def _table() -> pd.DataFrame:
        """A asks 75 and 75 per billion entities; B asks 300 and nothing per entity."""
        return _table(
            [100_000.0, 1_000_000.0],
            [720.0, 720.0],
            base_price_per_epoch=[75.0, PRICE],
            price_per_entity=[75.0, 0.0],
        )

    def test_the_count_prices_the_per_entity_part(self):
        """At 3 billion entities A asks 75 + 225 = 300, a fee of 280: fees of 1,000."""
        assert _scores(self._table(), entity_count=3_000_000_000) == pytest.approx([0.5, 1.0])

    def test_without_a_count_only_the_base_price_counts(self):
        """A's 75 is a fee of 70, for fees of 790. B's ratio of 1,000 is the best."""
        a, b = _scores(self._table())

        assert b == 1.0
        assert a == pytest.approx(math.log(100_000 / 790 / 10) / math.log(100))

    def test_the_agreement_cap_holds_the_fee(self):
        """At 30 billion entities A would ask 75 + 2,250, but the cap holds it to 300."""
        scores = _scores(self._table(), entity_count=30_000_000_000, agreement_cap=300.0)

        assert scores == pytest.approx([0.5, 1.0])

    @pytest.mark.parametrize("price", [math.nan, -1.0, "lots"], ids=["nan", "below-0", "text"])
    def test_a_price_that_cant_be_read_counts_as_0(self, price):
        """Selection drops such an indexer before it scores, so this is only a fallback."""
        table = self._table()
        table["base_price_per_epoch"] = pd.Series([price, PRICE], dtype=object)
        table["price_per_entity"] = pd.Series([price, 0.0], dtype=object)

        a, _ = _scores(table, entity_count=3_000_000_000)

        assert a == pytest.approx(math.log(100_000 / 720 / 10) / math.log(100))


class TestGroupMembers:
    """Dipper's figure for a member already holds this agreement at the price it is paid, so a
    member's fees are its query fees and that figure, with nothing added."""

    TABLE = staticmethod(lambda: _table([100_000.0, 100_000.0, 1_000_000.0], [720.0, 720.0, 720.0]))

    def test_a_member_is_not_charged_this_agreement_twice(self):
        """Both hold 1,280 of DIPs fees. A, a member, has fees of 720 + 1,280 = 2,000. B, a
        challenger, would take this agreement on top at its own 280: 2,280."""
        fees = {"A": 1_280.0, "B": 1_280.0}

        member, candidate, _ = _scores(self.TABLE(), dips_fees=fees, members=["A"])

        assert member == pytest.approx(math.log(100_000 / 2_000 / 10) / math.log(100))
        assert candidate == pytest.approx(math.log(100_000 / 2_280 / 10) / math.log(100))

    @pytest.mark.parametrize("held", [None, 0.0, 100.0], ids=["not-sent", "zero", "small"])
    def test_a_members_figure_counts_as_dipper_sent_it(self, held):
        """However small, dipper's figure is what A is paid, so its fees are 720 plus that, and
        neither its own price nor the entity count adds anything. The cap holds A's own fee to
        the others' 280, so it doesn't change the dearest fee the best ratio counts."""
        fees = {} if held is None else {"A": held}

        table = self.TABLE().assign(price_per_entity=[300.0, 0.0, 0.0])
        terms = {"entity_count": 10**12, "agreement_cap": PRICE}

        member, _, _ = _scores(table, dips_fees=fees, members=["A"], **terms)

        assert member == pytest.approx(math.log(100_000 / (720 + (held or 0)) / 10) / math.log(100))

    def test_the_selector_counts_the_group_it_was_given_as_members(self):
        processor = IndexerSelector(
            history=self.TABLE().assign(org=list("xyz"), destination_loc=list("xyz")),
            deployment_id=DeploymentId("QmGroup"),
            existing_agreements={DeploymentId("QmGroup"): [IndexerId("A")]},
            optimistic_dips_fees={"A": 1_280.0, "B": 1_280.0},
            price_ceiling=CEILING,
        )

        scores = processor.data.set_index("indexer")[STAKE_TO_FEES]
        assert scores["A"] == pytest.approx(math.log(100_000 / 2_000 / 10) / math.log(100))
        assert scores["B"] == pytest.approx(math.log(100_000 / 2_280 / 10) / math.log(100))


class TestWhoSetsTheBestRatio:
    def test_an_indexer_that_cant_be_picked_does_not_set_it(self):
        """A's ratio of 100,000 would halve B's score, but A is blocked, so B's 1,000 is the
        best and A, above it, is held at 1."""
        processor = IndexerSelector(
            history=_table([100_000_000.0, 1_000_000.0, 100_000.0], [720.0, 720.0, 720.0]).assign(
                org=list("xyz"), destination_loc=list("xyz")
            ),
            deployment_id=DeploymentId("QmScale"),
            indexer_denylist=[IndexerId("A")],
            price_ceiling=CEILING,
        )

        scores = processor.data.set_index("indexer")[STAKE_TO_FEES]
        assert scores.tolist() == pytest.approx([1.0, 1.0, 0.5])


class TestTheBestRatioCountsTheDearestFee:
    """The best ratio counts this agreement at the dearest fee among the indexers that set the
    scale. Each is still scored at its own price, so one asking less scores higher, up to 1, but
    it cannot push the others' scores down."""

    @staticmethod
    def _table(price_of_d: float, stake_of_d: float = 100_000.0) -> pd.DataFrame:
        """A, B and C ask 300, a fee of 280, beside 720 of query fees: ratios of 100, 400 and
        1,000. D has no query fees."""
        return _table(
            [100_000.0, 400_000.0, 1_000_000.0, stake_of_d],
            [720.0, 720.0, 720.0, 0.0],
            base_price_per_epoch=[PRICE, PRICE, PRICE, price_of_d],
        )

    @pytest.mark.parametrize("price", [1.0, 1e-6, 0.0], ids=["1-grt", "a-millionth", "nothing"])
    def test_a_tiny_price_scores_1_and_moves_no_one_else(self, price):
        """At its own price D's ratio is over 100,000, or has no limit. At the dearest fee, 280,
        it is 357, below C's 1,000, which stays the best."""
        *others, d = _scores(self._table(price))

        assert others == pytest.approx([0.5, math.log(40) / math.log(100), 1.0])
        assert d == 1.0

    def test_a_cheap_indexer_with_more_stake_sets_it_at_the_dearest_fee(self):
        """D's 2,800,000 over 280 is 10,000, so C's 1,000 scores 2/3 and A's 100 scores 1/3."""
        scores = _scores(self._table(1.0, stake_of_d=2_800_000.0))

        assert scores == pytest.approx([1 / 3, math.log(40) / math.log(1_000), 2 / 3, 1.0])

    def test_a_cheap_member_moves_no_one_else(self):
        """Dipper's figure holds D's 0.93 for this agreement. Counted at 280 instead, D's ratio
        is 357, below C's 1,000."""
        scores = _scores(self._table(1.0), dips_fees={"D": 28 / 30}, members=["D"])

        assert scores == pytest.approx([0.5, math.log(40) / math.log(100), 1.0, 1.0])

    def test_a_member_that_raised_its_price_moves_no_one_else(self):
        """D is paid 0.93 for this agreement but now asks 300. Only what dipper's figure holds
        is taken out for the dearest fee, so D still counts 280 there, for a ratio of 357."""
        scores = _scores(self._table(PRICE), dips_fees={"D": 28 / 30}, members=["D"])

        assert scores == pytest.approx([0.5, math.log(40) / math.log(100), 1.0, 1.0])

    def test_own_prices_set_it_when_no_ratio_at_the_dearest_fee_beats_the_minimum(self):
        """At 280 every ratio is at or below 10, but A's own is 2,143, so A scores 1 and the
        factor stays in."""
        table = _table([2_000.0, 5_000.0], [0.0, 720.0], base_price_per_epoch=[1.0, PRICE])

        assert _scores(table) == pytest.approx([1.0, 0.0])


class TestMissingStake:
    @pytest.mark.parametrize(
        "stake", [None, math.nan, math.inf, "a lot"], ids=["none", "nan", "infinite", "text"]
    )
    def test_an_indexer_with_no_stake_reading_scores_0_and_is_named(self, stake, caplog):
        table = _table([stake, 100_000.0, 1_000_000.0], [720.0, 720.0, 720.0])

        with caplog.at_level(logging.WARNING):
            scores = _scores(table)

        assert scores == pytest.approx([0.0, 0.5, 1.0])
        (warning,) = _stake_messages(caplog)
        assert "A" in warning.split() and "B" not in warning.split()

    def test_an_indexer_is_named_once_however_many_requests_score_it(self, caplog):
        with caplog.at_level(logging.WARNING):
            _scores(_table([None, 100_000.0, 1_000_000.0], [720.0, 720.0, 720.0]))
            _scores(_table([None, 100_000.0, 1_000_000.0], [720.0, 720.0, 720.0]))
            _scores(_table([None, None, 1_000_000.0], [720.0, 720.0, 720.0]))

        first, second = _stake_messages(caplog)
        assert "A" in first.split() and "B" in second.split() and "A" not in second.split()

    def test_a_warning_names_at_most_20_indexers_and_the_next_names_the_rest(self, caplog):
        count = STAKE_WARNING_NAMES + 5
        names = [f"I{number}" for number in range(count)]
        table = pd.DataFrame(
            {
                "indexer": [*names, "Z"],
                "total_query_fees": 720.0,
                "counted_stake": [None] * count + [1_000_000 * WEI],
                MINIMUM: 10.0,
            }
        )

        with caplog.at_level(logging.WARNING):
            _scores(table.copy())
            _scores(table.copy())

        first, second = _stake_messages(caplog)
        assert STAKE_WARNING_NAMES == 20
        assert first.endswith(": " + ", ".join(names[:20]))
        assert second.endswith(": " + ", ".join(names[20:]))

    def test_a_stake_of_exactly_0_is_not_missing(self, caplog):
        table = _table([0.0, 100_000.0, 1_000_000.0], [720.0, 720.0, 720.0])

        with caplog.at_level(logging.WARNING):
            scores = _scores(table)

        assert scores == pytest.approx([0.0, 0.5, 1.0])
        assert _stake_messages(caplog) == []

    def test_with_no_stake_reading_at_all_the_factor_is_left_out_and_counts_as_1(self):
        table = _table([None, math.nan, None], [720.0, 720.0, 720.0])

        scored = _normalize_metrics(table, price_ceiling=CEILING)

        assert scored[STAKE_TO_FEES].isna().all()
        assert _score_factors(_whole(scored))["stake_to_fees"].tolist() == [1.0, 1.0, 1.0]

    def test_leaving_the_factor_out_is_warned_about_once_in_10_minutes(self, caplog, monkeypatch):
        """3 scorings in the same 10 minutes log 1 warning, and the next says 2 were held back."""
        minute = 1_000
        monkeypatch.setattr(indexer_selection, "_current_minute", lambda: minute)
        table = _table([None, None], [720.0, 720.0])

        with caplog.at_level(logging.WARNING):
            for _ in range(3):
                _scores(table.copy())
            (first,) = _left_out_warnings(caplog)
            minute += indexer_selection.STAKE_WARNING_MINUTES
            _scores(table.copy())

        _, second = _left_out_warnings(caplog)
        assert first.endswith("with 0 held back since the last")
        assert second.endswith("with 2 held back since the last")

    def test_a_table_with_no_indexer_to_score_is_not_warned_about(self, caplog):
        with caplog.at_level(logging.WARNING):
            _scores(_table([], []))

        assert _stake_messages(caplog) == []

    def test_scores_without_a_stake_column_leave_it_out_too(self):
        table = pd.DataFrame({"indexer": ["A", "B"], "total_query_fees": [720.0, 720.0]})

        assert _normalize_metrics(table, price_ceiling=CEILING)[STAKE_TO_FEES].isna().all()

    def test_it_is_left_out_when_only_indexers_that_cant_be_picked_have_stake(self):
        """Every row that sets the scale is missing stake, so C's reading, which sets nothing,
        doesn't bring the factor back for C alone."""
        table = _table([None, None, 1_000_000.0], [720.0, 720.0, 720.0])
        sets_scale = pd.Series([True, True, False])

        scored = _normalize_metrics(table, price_ceiling=CEILING, scale_rows=sets_scale)

        assert scored[STAKE_TO_FEES].isna().all()

    def test_the_degraded_score_jobs_zeros_are_not_readings(self):
        """With nothing measured the score job sends every stake as 0 with no read time, and a
        stake-to-fees score of its own of 0.5, which is not used."""
        table = _table(
            [0.0, 0.0, 0.0],
            [0.0, 0.0, 0.0],
            stake_read_at=[None, None, None],
            norm_stake_to_fees=[0.5, 0.5, 0.5],
        )

        scored = _normalize_metrics(table, price_ceiling=CEILING)

        assert scored[STAKE_TO_FEES].isna().all()

    def test_a_stake_of_0_that_was_read_is_a_reading(self, caplog):
        """Every stake was read as 0, so the factor is left out for the best ratio of 0, not
        for want of a stake reading."""
        table = _table([0.0, 0.0], [720.0, 720.0], stake_read_at=["2026-12-01T09:00:00Z"] * 2)

        with caplog.at_level(logging.WARNING):
            scores = _scores(table)

        assert all(math.isnan(score) for score in scores)
        (warning,) = _stake_messages(caplog)
        assert "best stake-to-fees ratio" in warning and "stake reading" not in warning

    def test_a_pushed_score_is_never_used_in_place_of_the_formula(self):
        table = _table([100_000.0, 1_000_000.0], [720.0, 720.0], norm_stake_to_fees=[0.9, 0.1])

        assert _scores(table) == pytest.approx([0.5, 1.0])


def _whole(scored: pd.DataFrame) -> pd.DataFrame:
    """A table _score_factors takes: the stake-to-fees scores beside 1 for every other part."""
    parts = ("uptime_score", "freshness", "success_rate", "lat_lin_reg_coefficient")
    prices = ("base_price_per_epoch", "price_per_entity")
    return scored.assign(**{f"norm_{part}": 1.0 for part in (*parts, *prices)})


class TestNoCeiling:
    """The payer's ceiling scores prices but plays no part in stake-to-fees, where each
    challenger's own price counts whether or not the request sets one."""

    @staticmethod
    def _priced() -> pd.DataFrame:
        return _table(
            [100_000.0, 400_000.0, 1_000_000.0],
            [720.0, 720.0, 720.0],
            base_price_per_epoch=[150.0, 300.0, 240.0],
        )

    def test_the_ceiling_moves_no_stake_to_fees_score(self):
        assert _scores(self._priced()) == _scores(self._priced(), price_ceiling=CEILING)

    def test_a_selection_request_without_a_ceiling_is_not_warned_about(self, caplog):
        history = self._priced().assign(org=list("xyz"), destination_loc=list("xyz"))

        with caplog.at_level(logging.WARNING):
            IndexerSelector(history=history, deployment_id=DeploymentId("QmNoCeiling"))

        assert _stake_messages(caplog) == []


# ---------------------------------------------------------------------------------------------
# Through the service
# ---------------------------------------------------------------------------------------------

CHAIN, OTHER_CHAIN = "arbitrum-one", "base"
DEPLOYMENT = "QmStakeToFees"
A, B, C = ("0x" + pair * 20 for pair in ("a1", "b2", "c3"))
READ_AT = "2026-12-01T09:00:00Z"


def _pushed(indexer: str, stake: Optional[float], fees: Optional[float], **changes: Any) -> dict:
    """1 indexer as the score job pushes it, priced at 150 on 2 chains, with an operator and a
    place of its own. Its stake is given in GRT and pushed in wei."""
    in_wei = _in_wei(stake)
    record = {
        "indexer": indexer,
        "url": f"https://{indexer[2:8]}.example/",
        "lat_lin_reg_coefficient": 0.012,
        "lat_coefficient_upper_bound": 0.016,
        "lat_normalized_score": 0.7,
        "latency_ms": 120.0,
        "uptime_score": 0.99,
        "success_rate": 0.98,
        "stake_to_fees": in_wei / fees if stake and fees else None,
        "total_query_fees": fees,
        "counted_stake": in_wei,
        "stake_read_at": None if stake is None else READ_AT,
        MINIMUM: None if stake is None else 10.0,
        "org": f"org-{indexer[2:4]}",
        "dst_lat": int(indexer[2:4], 16) / 4,
        "dst_lon": 4.9,
        "computed_at": datetime.now(timezone.utc).isoformat(),
        "dips_info_available": True,
        "dips_min_grt_per_30_days": f'{{"{CHAIN}": "150", "{OTHER_CHAIN}": "150"}}',
        "dips_min_grt_per_billion_entities_per_30_days": "200",
        "dips_supported_networks": f'["{CHAIN}", "{OTHER_CHAIN}"]',
    }
    return {**record, **changes}


# Each one's base price of 150 is a fee of 140 for this agreement, which brings the query fees
# to 1,000, 1,000 and 10,000: ratios of 100, 1,000 and 10.
MEASURED = [
    _pushed(A, 100_000.0, 860.0),
    _pushed(B, 1_000_000.0, 860.0),
    _pushed(C, 100_000.0, 9_860.0),
]
# Ratios of 4, 8 and 6 on fees of 1,000: none above the contract minimum of 10.
TOO_LITTLE_STAKE = [
    _pushed(A, 4_000.0, 860.0),
    _pushed(B, 8_000.0, 860.0),
    _pushed(C, 6_000.0, 860.0),
]
# What the score job sends when it could not read stake: no stake, fees or read time.
WITHOUT_STAKE = [_pushed(indexer, None, None) for indexer in (A, B, C)]
# What its last-resort fallback sends: every stake and fee 0, no read time, its own 0.5.
DEGRADED = [
    _pushed(
        indexer,
        0.0,
        0.0,
        stake_read_at=None,
        norm_stake_to_fees=0.5,
        latency_ms=None,
        **{MINIMUM: None},
    )
    for indexer in (A, B, C)
]


@pytest.fixture
def load(tmp_path, monkeypatch) -> Iterator[Callable[..., TestClient]]:
    """Load the given indexers' scores into a fresh service with no token and no exempt chain,
    and give a client for it."""
    for name in ("IISA_PUSH_TOKEN", "IISA_READ_TOKEN", "IISA_REQUIRE_PUSH_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.delenv("IISA_FRESHNESS_EXEMPT_CHAINS", raising=False)
    monkeypatch.setenv("IISA_FRESHNESS_FILE_PATH", str(tmp_path / "freshness.json"))
    monkeypatch.setenv("IISA_SYNC_STATUS_FILE_PATH", str(tmp_path / "sync_status.json"))
    monkeypatch.setattr(score_loader, "SCORES_FILE_PATH", str(tmp_path / "scores.json"))
    endpoints.get_settings.cache_clear()

    def load(records: list[dict]) -> TestClient:
        state = IISAState()
        state.initialize(Settings())
        state.load_scores_from_records(list(records))
        endpoints._state = state
        return TestClient(app, raise_server_exceptions=False)

    yield load
    endpoints._state = IISAState()
    endpoints.get_settings.cache_clear()


def _select(client: TestClient, **request: Any) -> dict[str, Any]:
    """Make 1 selection for 2 indexers and return the record the service kept of it."""
    body = {"deployment_id": DEPLOYMENT, "chain_id": CHAIN, "num_candidates": 2, **request}
    reply = client.post("/select-indexers", json=body)
    assert reply.status_code == 200, reply.text
    return client.get("/selections", params={"deployment": DEPLOYMENT}).json()["records"][0]


def _recorded(record: dict[str, Any], part: str = "factors") -> dict[str, Optional[float]]:
    """Each candidate's stake-to-fees factor in a selection's record, or its component."""
    return {entry["indexer"]: entry[part].get("stake_to_fees") for entry in record["candidates"]}


def _chain_entries(client: TestClient) -> dict[str, dict[str, Any]]:
    """Each indexer's entry on arbitrum-one from GET /scores/weighted."""
    body = client.get("/scores/weighted").json()
    return {entry["indexer"]: entry["chains"][CHAIN] for entry in body["scores"]}


def _left_out_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [m for m in _stake_messages(caplog) if "left out" in m]


class TestASelection:
    def test_a_selections_record_shows_stake_to_fees_as_a_factor(self, load):
        record = _select(load(MEASURED), max_grt_per_30_days=CEILING)

        assert _recorded(record) == pytest.approx({A: 0.5, B: 1.0, C: 0.0})
        assert _recorded(record, "components") == pytest.approx({A: 0.5, B: 1.0, C: 0.0})
        assert record["stake_to_fees_left_out"] is False
        for entry in record["candidates"]:
            assert tuple(entry["factors"]) == SCORE_FACTORS
            assert entry["weighted_score"] == pytest.approx(math.prod(entry["factors"].values()))

    def test_the_request_s_dips_fees_and_members_reach_the_formula(self, load):
        """A and C both hold 1,140 of DIPs fees. A is a member, so its fees are 860 + 1,140 =
        2,000; C's are 9,860 + 1,140 + its own 140."""
        record = _select(
            load(MEASURED),
            max_grt_per_30_days=CEILING,
            existing_indexers=[A],
            optimistic_dips_fees={A: 1_140.0, C: 1_140.0},
        )

        assert _recorded(record) == pytest.approx(
            {A: math.log(100_000 / 2_000 / 10) / math.log(100), B: 1.0, C: 0.0}
        )

    @pytest.mark.parametrize("pushed", [WITHOUT_STAKE, DEGRADED], ids=["no-stake", "degraded"])
    def test_with_no_stake_read_selection_carries_on_and_says_so(self, load, pushed, caplog):
        """Every request would repeat the warning, so 2 selections log it once between them."""
        client = load(pushed)

        with caplog.at_level(logging.WARNING):
            record = _select(client, max_grt_per_30_days=CEILING)
            _select(client, max_grt_per_30_days=CEILING)

        assert len(record["final_group"]) == 2
        assert _recorded(record) == {A: 1.0, B: 1.0, C: 1.0}
        assert _recorded(record, "components") == {A: None, B: None, C: None}
        assert record["stake_to_fees_left_out"] is True
        assert all(entry["weighted_score"] > 0 for entry in record["candidates"])
        (warning,) = _left_out_warnings(caplog)
        assert "score job" in warning

    def test_with_no_ratio_above_the_minimum_selection_carries_on_and_says_so(self, load, caplog):
        """Fees are 1,000 each with each one's own 140, so the ratios are 4, 8 and 6."""
        client = load(TOO_LITTLE_STAKE)

        with caplog.at_level(logging.WARNING):
            record = _select(client, max_grt_per_30_days=CEILING)

        assert len(record["final_group"]) == 2
        assert _recorded(record) == {A: 1.0, B: 1.0, C: 1.0}
        assert _recorded(record, "components") == {A: None, B: None, C: None}
        assert record["stake_to_fees_left_out"] is True
        assert all(entry["weighted_score"] > 0 for entry in record["candidates"])
        (warning,) = _left_out_warnings(caplog)
        assert "is 8, not above the contract minimum stake-to-fees ratio of 10" in warning

    def test_a_request_without_a_ceiling_counts_the_same_fees(self, load, caplog):
        client = load(MEASURED)

        with caplog.at_level(logging.WARNING):
            record = _select(client)

        assert _recorded(record) == pytest.approx({A: 0.5, B: 1.0, C: 0.0})
        assert _stake_messages(caplog) == []

    def test_the_entity_count_and_the_cap_reach_the_formula(self, load):
        """Each one asks 150 and 200 per billion entities: 1,050 at 4.5 billion entities, which
        the cap of 450 holds to a fee of 420. A's fees are 860 + 420 = 1,280."""
        record = _select(
            load(MEASURED),
            max_grt_per_30_days=CEILING,
            latest_entity_count=4_500_000_000,
            max_agreement_grt_per_30_days=450.0,
        )

        best = 1_000_000 / 1_280
        assert _recorded(record)[A] == pytest.approx(
            math.log(100_000 / 1_280 / 10) / math.log(best / 10)
        )
        assert record["request"]["latest_entity_count"] == 4_500_000_000
        assert record["request"]["max_agreement_grt_per_30_days"] == 450.0

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("latest_entity_count", -1),
            ("latest_entity_count", 2**64 + 1),
            ("latest_entity_count", 1.5),
            ("max_agreement_grt_per_30_days", 0),
            ("max_agreement_grt_per_30_days", -5.0),
        ],
        ids=["count-below-0", "count-above-u64", "count-not-whole", "cap-0", "cap-below-0"],
    )
    def test_a_count_or_cap_that_cant_be_right_is_refused(self, load, field, value):
        body = {"deployment_id": DEPLOYMENT, "chain_id": CHAIN, "num_candidates": 2, field: value}

        reply = load(MEASURED).post("/select-indexers", json=body)

        assert reply.status_code == 422
        assert reply.json()["detail"][0]["loc"] == ["body", field]


class TestTheScoreEndpoints:
    def test_each_chain_entry_has_stake_to_fees_as_a_factor(self, load):
        """Each indexer's own base price, 150, is a fee of 140, so A's fees are 1,000."""
        entries = _chain_entries(load(MEASURED))

        expected = 0.5
        assert tuple(entries[A]["factors"]) == SCORE_FACTORS
        assert entries[A]["factors"]["stake_to_fees"] == pytest.approx(expected)
        assert entries[A]["components"]["stake_to_fees"] == pytest.approx(expected)
        assert entries[B]["factors"]["stake_to_fees"] == 1.0
        assert entries[A]["weighted_score"] == pytest.approx(
            math.prod(entries[A]["factors"].values())
        )

    def test_get_score_agrees(self, load):
        client = load(MEASURED)

        single = client.post("/get-score", json={"indexer_id": A}).json()

        assert single["chains"][CHAIN] == _chain_entries(client)[A]

    def test_the_formula_block_gives_values_2_weights_and_the_minimum_ratio(self, load):
        formula = load(MEASURED).get("/scores/weighted").json()["formula"]

        assert formula["value_weights"] == {"base_price": 0.8, "price_per_entity": 0.2}
        assert formula["contract_minimum_stake_to_fees_ratio"] == 10

    def test_the_formula_block_gives_the_minimum_the_scores_carry(self, load):
        records = [{**record, MINIMUM: 20.0} for record in MEASURED]

        formula = load(records).get("/scores/weighted").json()["formula"]

        assert formula["contract_minimum_stake_to_fees_ratio"] == 20

    def test_the_formula_block_gives_10_for_scores_without_a_minimum(self, load):
        records = [{k: v for k, v in record.items() if k != MINIMUM} for record in MEASURED]

        formula = load(records).get("/scores/weighted").json()["formula"]

        assert formula["contract_minimum_stake_to_fees_ratio"] == 10

    def test_no_ceiling_there_is_expected_so_it_is_not_a_warning(self, load, caplog):
        client = load(MEASURED)

        with caplog.at_level(logging.WARNING):
            client.get("/scores/weighted")

        assert _stake_messages(caplog) == []

    @pytest.mark.parametrize("pushed", [WITHOUT_STAKE, DEGRADED], ids=["no-stake", "degraded"])
    @pytest.mark.parametrize("route", ["weighted", "get-score"])
    def test_with_no_stake_read_the_factor_is_left_out_and_warned_about_once(
        self, load, pushed, route, caplog
    ):
        """The indexers are priced on 2 chains, each scored on its own, and the request is made
        twice, but the warning is logged once."""
        client = load(pushed)

        with caplog.at_level(logging.WARNING):
            for _ in range(2):
                if route == "weighted":
                    entry = _chain_entries(client)[A]
                else:
                    reply = client.post("/get-score", json={"indexer_id": A})
                    entry = reply.json()["chains"][CHAIN]

        assert entry["factors"]["stake_to_fees"] == 1.0
        assert "stake_to_fees" not in entry["components"]
        assert entry["weighted_score"] > 0
        (warning,) = _left_out_warnings(caplog)
        assert "score job" in warning

    def test_with_no_ratio_above_the_minimum_the_factor_is_left_out(self, load):
        """Every base price is 150, so each one's fee for this agreement is 140 and the best
        ratio, B's, is 8,000 over 1,000."""
        entry = _chain_entries(load(TOO_LITTLE_STAKE))[B]

        assert entry["factors"]["stake_to_fees"] == 1.0
        assert "stake_to_fees" not in entry["components"]
        assert entry["weighted_score"] > 0


def test_wei_stakes_pushed_to_the_service_are_scored_in_grt(load):
    """Through POST /scores, as the score job sends them: A's stake and query fees are a real
    mainnet row, and B's are the largest of each seen there. Every base price is 150, so each
    one's fee for this agreement is 140."""
    client = load(MEASURED)
    pushed = [
        {
            **MEASURED[0],
            "counted_stake": 2.808143428e23,
            "total_query_fees": 1991.0860069795,
        },
        {**MEASURED[1], "counted_stake": 1.54e26, "total_query_fees": 214_197.0},
    ]

    reply = client.post("/scores", json=pushed)

    assert reply.status_code == 200, reply.text
    ratio_of_a = 280_814.3428 / (1991.0860069795 + 140)
    best = 154_000_000 / (214_197 + 140)
    entries = _chain_entries(client)
    assert entries[B]["components"]["stake_to_fees"] == 1.0
    assert entries[A]["components"]["stake_to_fees"] == pytest.approx(
        math.log(ratio_of_a / 10) / math.log(best / 10)
    )


class TestHealth:
    @pytest.mark.parametrize(
        ("pushed", "loaded"),
        [(MEASURED, True), (WITHOUT_STAKE, False), (DEGRADED, False)],
        ids=["measured", "no-stake", "degraded"],
    )
    def test_health_says_whether_any_stake_reading_is_loaded(self, load, pushed, loaded):
        assert load(pushed).get("/health").json()["stake_loaded"] is loaded

    def test_it_is_false_before_any_scores_are_loaded(self, load):
        client = load(MEASURED)
        endpoints._state = IISAState()

        assert client.get("/health").json()["stake_loaded"] is False


def test_the_selection_record_line_carries_the_flag(load, caplog):
    client = load(WITHOUT_STAKE)

    with caplog.at_level(logging.INFO, logger="iisa-service"):
        _select(client, max_grt_per_30_days=CEILING)

    (line,) = [r.getMessage() for r in caplog.records if r.getMessage().startswith(LOG_PREFIX)]
    assert '"stake_to_fees_left_out":true' in line
