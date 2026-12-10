"""The stake the score job pushes is the stake the contract counts when an indexer collects fees
through SubgraphService: the indexer's own stake in its provision to SubgraphService, plus the
stake delegated to that provision up to the delegation ratio times its own stake. Tokens that are
thawing count on neither side. The job reads it from the network subgraph, where SubgraphService
is the 1 data service with a stake-to-fees ratio set.
"""

import logging
import os
import re
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

jobs_path = Path(__file__).parents[2] / "cronjobs" / "compute_scores"
sys.path.insert(0, str(jobs_path))

from counted_stake import read_counted_stake  # noqa: E402
from redpanda import RedpandaProvider  # noqa: E402

WEI = 10**18
SUBGRAPH_SERVICE = "0x" + "5e" * 20
OTHER_SERVICE = "0x" + "07" * 20
A, B = ("0x" + letter * 40 for letter in "ab")
NOW = datetime(2026, 11, 11, 11, 30, tzinfo=timezone.utc)
STAKE = "counted_stake"


def _service(
    address: str = SUBGRAPH_SERVICE, ratio: Optional[int] = 16, stake_to_fees: str = "10"
) -> dict[str, Any]:
    """A data service as the network subgraph lists it. Its stake-to-fees ratio is above 0 only
    for SubgraphService, the only data service that sets one."""
    return {"id": address, "delegationRatio": ratio, "stakeToFeesRatio": stake_to_fees}


def _provision(
    indexer: str,
    tokens: int,
    thawing: int = 0,
    delegated: int = 0,
    delegated_thawing: int = 0,
    service: str = SUBGRAPH_SERVICE,
) -> dict[str, Any]:
    """An indexer's provision to a data service. Amounts are given in GRT and held in wei."""
    return {
        "id": f"{indexer}-{service}",
        "indexer": {"id": indexer},
        "dataService": {"id": service},
        "tokensProvisioned": str(tokens * WEI),
        "tokensThawing": str(thawing * WEI),
        "delegatedTokens": str(delegated * WEI),
        "delegatedThawingTokens": str(delegated_thawing * WEI),
    }


PAGING = ("first: $first", "id_gt: $lastId", "orderBy: id")
TO_1_SERVICE = "dataService: $dataService"
AT_BLOCK = "block: { number: $block }"
# The fake subgraph's latest block before its first request. Every request moves it on by 1.
HEAD = 250_000_000
LATEST = object()
# What the gateway answers when no copy of the subgraph it tried has the block a query names.
MISSING_BLOCK = "bad indexers: {0x1234: Unavailable(missing block: 250000001, latest: 250000000)}"


def _reply(body: dict[str, Any]) -> MagicMock:
    reply = MagicMock()
    reply.json.return_value = body
    return reply


class FakeSubgraph:
    """Stands in for the network subgraph behind a gateway. Its latest block moves on by 1 with
    every request, and _meta reports it. A paged query is answered from the entities held, in
    id order from the cursor, with only the fields the query names and, where it names a data
    service, only the rows that belong to it. A query that names no block may be answered by a
    copy that is behind, which holds `behind` in place of the entities of the same name.
    `pages` counts the requests, and `asked_at` lists the block each page named.
    """

    def __init__(
        self,
        indexers: list[str],
        provisions: list[dict[str, Any]],
        services: Optional[list[dict[str, Any]]] = None,
    ) -> None:
        self.entities = {
            "indexers": [{"id": indexer} for indexer in indexers],
            "provisions": provisions,
            "dataServices": [_service()] if services is None else services,
        }
        self.behind: dict[str, list[dict[str, Any]]] = {}
        self.head = HEAD
        self.meta: Any = LATEST
        self.named_block_is_missing = False
        self.pages: Counter[str] = Counter()
        self.asked_at: list[tuple[str, Optional[int]]] = []

    def post(self, _url: str, json: dict[str, Any], timeout: int) -> MagicMock:
        query, variables = json["query"], json.get("variables") or {}
        self.head += 1
        if "_meta" in query:
            self.pages["_meta"] += 1
            meta = {"block": {"number": self.head}} if self.meta is LATEST else self.meta
            return _reply({"data": {"_meta": meta}})
        (entity,) = [name for name in self.entities if f"{name}(" in query]
        assert all(clause in query for clause in PAGING), f"{entity} is not paged by id: {query}"
        self.pages[entity] += 1
        block = variables.get("block") if AT_BLOCK in query else None
        self.asked_at.append((entity, block))
        if block is not None and (self.named_block_is_missing or block > self.head):
            return _reply({"errors": [{"message": MISSING_BLOCK}]})
        held = self.entities if block is not None else {**self.entities, **self.behind}
        rows = held[entity]
        if TO_1_SERVICE in query:
            rows = [row for row in rows if row["dataService"]["id"] == variables["dataService"]]
        after_cursor = [row for row in rows if row["id"] > variables["lastId"]]
        page = sorted(after_cursor, key=lambda row: row["id"])[: variables["first"]]
        asked_for = [
            {field: value for field, value in row.items() if re.search(rf"\b{field}\b", query)}
            for row in page
        ]
        return _reply({"data": {entity: asked_for}})


@pytest.fixture(autouse=True)
def no_retry_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    """Skip the waits between attempts at reading the subgraph, about 30 seconds in all."""
    monkeypatch.setattr(read_counted_stake.retry, "sleep", lambda _seconds: None)


def _read(
    subgraph: FakeSubgraph, fees: Optional[dict[str, float]] = None, held: Any = None
) -> pd.DataFrame:
    """The job's stake read at NOW, answered by subgraph, with held as the scores iisa holds."""
    env = {
        "REDPANDA_BOOTSTRAP_SERVERS": "localhost:9092",
        "GRAPH_NETWORK_SUBGRAPH_URL": "http://s/",
    }
    with patch.dict(os.environ, env):
        provider = RedpandaProvider()
    provider._fees_per_indexer = fees or {}
    with (
        patch("subgraph.requests.post", side_effect=subgraph.post),
        patch.object(provider, "held_scores", return_value=held),
        patch("redpanda.utc_now", return_value=NOW),
    ):
        return provider.fetch_stake_to_fees()


def _held(read_at: datetime) -> dict[str, Any]:
    """The scores iisa holds after an earlier run read a stake of 500,000 GRT for A at read_at."""
    row = {"indexer": A, STAKE: 5e23, "total_query_fees": 10.0}
    return {"scores": [{**row, "stake_read_at": read_at.isoformat()}]}


def _grt(stake: pd.DataFrame) -> dict[str, float]:
    """Each indexer's pushed stake, which is in wei, as GRT."""
    return {indexer: wei / WEI for indexer, wei in stake[STAKE].items()}


# Own stake of 900,000 GRT: 1,000,000 provisioned less 100,000 thawing. The delegation ratio of
# 16 lets up to 14,400,000 GRT of delegation count.
OWN = {"tokens": 1_000_000, "thawing": 100_000}


class TestTheContractMinimum:
    def test_every_row_carries_subgraph_services_stake_to_fees_ratio(self):
        """The least stake SubgraphService lets back each unit of fees, read at the same block."""
        services = [_service(stake_to_fees="12"), _service(OTHER_SERVICE, stake_to_fees="0")]
        subgraph = FakeSubgraph([A, B], [_provision(A, **OWN)], services)

        assert _read(subgraph)["contract_minimum_stake_to_fees_ratio"].tolist() == [12.0, 12.0]


class TestTheFormula:
    def test_delegation_over_the_cap_counts_up_to_the_ratio_times_own_stake(self):
        """19,000,000 GRT of delegation is not thawing, but only 14,400,000 of it counts."""
        provision = _provision(A, **OWN, delegated=20_000_000, delegated_thawing=1_000_000)

        stake = _read(FakeSubgraph([A], [provision]))

        assert _grt(stake) == {A: 15_300_000}
        assert stake.loc[A, STAKE] == float(15_300_000 * WEI)

    def test_delegation_under_the_cap_counts_in_full(self):
        """4,000,000 GRT of delegation is not thawing, and all of it counts."""
        provision = _provision(A, **OWN, delegated=5_000_000, delegated_thawing=1_000_000)

        assert _grt(_read(FakeSubgraph([A], [provision]))) == {A: 4_900_000}

    def test_the_cap_uses_the_delegation_ratio_subgraph_service_sets(self):
        """With a ratio of 2, 1,800,000 GRT of the delegation counts."""
        provision = _provision(A, **OWN, delegated=20_000_000)
        subgraph = FakeSubgraph([A], [provision], [_service(ratio=2)])

        assert _grt(_read(subgraph)) == {A: 2_700_000}

    def test_a_delegation_ratio_of_0_counts_own_stake_only(self):
        """The contract allows a ratio of 0, and then no delegation counts."""
        provision = _provision(A, **OWN, delegated=20_000_000)
        subgraph = FakeSubgraph([A], [provision], [_service(ratio=0)])

        stake = _read(subgraph)

        assert _grt(stake) == {A: 900_000}
        assert stake.loc[A, "stake_read_at"] == pd.Timestamp(NOW)

    def test_an_indexer_with_no_delegation_has_its_own_stake(self):
        assert _grt(_read(FakeSubgraph([A], [_provision(A, **OWN)]))) == {A: 900_000}

    def test_the_jobs_own_ratio_follows_the_counted_stake(self):
        provision = _provision(A, **OWN, delegated=20_000_000, delegated_thawing=1_000_000)

        stake = _read(FakeSubgraph([A], [provision]), fees={A: 100.0})

        assert stake.loc[A, "stake_to_fees"] == float(15_300_000 * WEI) / 100.0

    def test_more_thawing_than_held_counts_as_none_and_is_warned_about(self, caplog):
        """The contract never allows it, but the subgraph does not lower thawing tokens after a
        slash. Own stake is then 0, and so is the delegation that may count."""
        provision = _provision(A, 100_000, thawing=150_000, delegated=5_000_000)

        with caplog.at_level(logging.WARNING):
            stake = _read(FakeSubgraph([A], [provision]))

        assert _grt(stake) == {A: 0}
        (warning,) = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
        assert "thawing" in warning and A in warning


class TestWhichProvisionCounts:
    def test_an_indexer_with_no_provision_to_subgraph_service_gets_0_with_a_read_time(self):
        """B cannot collect fees through SubgraphService, so its stake is a real 0."""
        stake = _read(FakeSubgraph([A, B], [_provision(A, 1_000_000)]))

        assert _grt(stake) == {A: 1_000_000, B: 0}
        assert stake.loc[B, "stake_read_at"] == pd.Timestamp(NOW)

    def test_a_provision_to_another_data_service_is_ignored(self):
        """A has a provision to each data service and B only to the other one, which sets no
        stake-to-fees ratio."""
        other = _service(OTHER_SERVICE, ratio=None, stake_to_fees="0")
        provisions = [
            _provision(A, 1_000_000),
            _provision(A, 7_000_000, delegated=9_000_000, service=OTHER_SERVICE),
            _provision(B, 3_000_000, service=OTHER_SERVICE),
        ]

        stake = _read(FakeSubgraph([A, B], provisions, [_service(), other]))

        assert _grt(stake) == {A: 1_000_000, B: 0}

    def test_only_provisions_to_subgraph_service_are_asked_for(self):
        """2,300 provisions go to another data service. The subgraph is asked only for those to
        SubgraphService, so the 1 there is comes back in 1 page."""
        other = _service(OTHER_SERVICE, ratio=None, stake_to_fees="0")
        elsewhere = [
            _provision(f"0x{number:040x}", 1, service=OTHER_SERVICE) for number in range(1, 2_301)
        ]
        subgraph = FakeSubgraph([A], [_provision(A, 1_000_000), *elsewhere], [_service(), other])

        assert _grt(_read(subgraph)) == {A: 1_000_000}
        assert subgraph.pages["provisions"] == 1

    def test_every_provision_is_read_when_they_fill_more_than_1_page(self):
        """2,300 indexers, each with a provision of its own size: 3 pages of up to 1,000."""
        indexers = [f"0x{number:040x}" for number in range(1, 2_301)]
        provisions = [_provision(indexer, int(indexer, 16)) for indexer in indexers]
        subgraph = FakeSubgraph(indexers, provisions)

        stake = _read(subgraph)

        assert subgraph.pages["provisions"] == 3
        assert _grt(stake) == {indexer: int(indexer, 16) for indexer in indexers}


class TestItIsAllReadAt1Block:
    """The gateway may answer each query, and each page of it, from a copy of the subgraph at a
    different block. The read takes the latest block from _meta first and names it on every
    page, so the indexers and their provisions are as they stood at that 1 block."""

    def test_a_newly_provisioned_indexer_is_not_read_as_having_no_stake(self):
        """B made its provision moments ago, and a copy that is behind does not have it yet. A
        read that named no block could list B from 1 copy and its provisions from the other,
        and push B with a stake of 0 and a fresh read time."""
        subgraph = FakeSubgraph([A, B], [_provision(A, 1_000_000), _provision(B, 500_000)])
        subgraph.behind = {"provisions": [_provision(A, 1_000_000)]}

        assert _grt(_read(subgraph)) == {A: 1_000_000, B: 500_000}

    def test_every_page_of_every_query_names_the_block_meta_gave(self):
        """7 pages follow the _meta query, and the latest block moves on under each of them."""
        indexers = [f"0x{number:040x}" for number in range(1, 2_301)]
        subgraph = FakeSubgraph(indexers, [_provision(indexer, 1) for indexer in indexers])

        _read(subgraph)

        assert subgraph.pages == {"_meta": 1, "dataServices": 1, "indexers": 3, "provisions": 3}
        assert [block for _, block in subgraph.asked_at] == [HEAD + 1] * 7

    NO_BLOCK_NUMBER = [
        None,
        {},
        {"block": None},
        {"block": {"number": None}},
        {"block": {"number": "250000001"}},
        {"block": {"number": -1}},
    ]

    @pytest.mark.parametrize("meta", NO_BLOCK_NUMBER, ids=repr)
    def test_a_meta_reply_without_a_block_number_fails_the_read(self, meta, caplog):
        """Each of the 5 attempts asks _meta again, and nothing is read without a block."""
        subgraph = FakeSubgraph([A], [_provision(A, 1_000_000)])
        subgraph.meta = meta

        with caplog.at_level(logging.ERROR):
            stake = _read(subgraph)

        assert stake.empty
        assert "no block number" in caplog.text
        assert subgraph.pages == {"_meta": 5}

    def test_an_error_for_the_named_block_fails_the_read(self, caplog):
        """Every copy that answers is behind the block _meta gave, and says so. Each of the 5
        attempts starts again from a newer block, nothing is read without one, and the reading
        iisa holds from a day ago is reused."""
        read_at = NOW - timedelta(hours=24)
        subgraph = FakeSubgraph([A], [_provision(A, 1_000_000)])
        subgraph.named_block_is_missing = True

        with caplog.at_level(logging.ERROR):
            stake = _read(subgraph, held=_held(read_at))

        assert stake.loc[A, STAKE] == 5e23
        assert stake.loc[A, "stake_read_at"] == pd.Timestamp(read_at)
        assert "missing block" in caplog.text
        assert subgraph.pages == {"_meta": 5, "dataServices": 5}
        assert [block for _, block in subgraph.asked_at] == [HEAD + n for n in (1, 3, 5, 7, 9)]


class TestAFailedRead:
    """Without exactly 1 SubgraphService and its delegation ratio the stake can't be worked out,
    so the read counts as failed: an error is logged and an earlier reading is reused where it
    is recent enough."""

    PROBLEMS = [
        pytest.param([], "0 data services", id="no-subgraph-service"),
        pytest.param([_service(), _service(OTHER_SERVICE)], "2 data services", id="2-of-them"),
        pytest.param([_service(ratio=None)], "delegation ratio of None", id="ratio-missing"),
        pytest.param([_service(ratio=-1)], "delegation ratio of -1", id="ratio-below-0"),
    ]

    @pytest.mark.parametrize(("services", "problem"), PROBLEMS)
    def test_the_error_log_says_which_problem_it_was(self, services, problem, caplog):
        subgraph = FakeSubgraph([A], [_provision(A, 1_000_000)], services)

        with caplog.at_level(logging.ERROR):
            stake = _read(subgraph)

        assert stake.empty
        (error,) = [record for record in caplog.records if record.levelno == logging.ERROR]
        assert "Failed to fetch stake data" in error.getMessage()
        assert problem in caplog.text

    @pytest.mark.parametrize(("services", "problem"), PROBLEMS)
    def test_an_earlier_reading_is_reused_where_it_is_recent_enough(self, services, problem):
        """iisa holds a reading from a day ago, which is under the limit of 60 hours."""
        read_at = NOW - timedelta(hours=24)
        subgraph = FakeSubgraph([A], [_provision(A, 1_000_000)], services)

        stake = _read(subgraph, held=_held(read_at))

        assert stake.loc[A, STAKE] == 5e23
        assert stake.loc[A, "stake_read_at"] == pd.Timestamp(read_at)

    def test_the_read_is_tried_5_times_before_it_counts_as_failed(self):
        subgraph = FakeSubgraph([A], [_provision(A, 1_000_000)], services=[])

        assert _read(subgraph).empty
        assert subgraph.pages == {"_meta": 5, "dataServices": 5}

    def test_a_later_attempt_can_still_read_the_stake(self):
        """The gateway may first answer from an indexer whose copy of the subgraph is behind
        and lists no SubgraphService yet."""
        subgraph = FakeSubgraph([A], [_provision(A, 1_000_000)], services=[])
        answer = subgraph.post

        def answer_then_catch_up(*args: Any, **kwargs: Any) -> MagicMock:
            reply = answer(*args, **kwargs)
            if subgraph.pages["dataServices"]:
                subgraph.entities["dataServices"] = [_service()]
            return reply

        subgraph.post = answer_then_catch_up

        assert _grt(_read(subgraph)) == {A: 1_000_000}
        assert subgraph.pages["dataServices"] == 2

    def test_a_reply_with_no_provision_to_subgraph_service_fails_the_read(self, caplog):
        """Every indexer would get a stake of 0, which a copy of the subgraph that is behind
        explains far better than a network where no indexer can collect fees."""
        elsewhere = _provision(A, 1_000_000, service=OTHER_SERVICE)

        with caplog.at_level(logging.ERROR):
            stake = _read(FakeSubgraph([A], [elsewhere]))

        assert stake.empty
        assert "no provisions to SubgraphService" in caplog.text

    @pytest.mark.parametrize("broken", [{"id": None}, {"id": 7}, {}], ids=repr)
    def test_an_indexer_without_a_text_id_fails_the_read(self, broken, caplog):
        """Turned into text, its id would be pushed as a row for an indexer named None or 7."""
        subgraph = FakeSubgraph([A, B], [_provision(A, 1_000_000)])
        answer = subgraph.post

        def answer_with_a_broken_row(*args: Any, **kwargs: Any) -> MagicMock:
            reply = answer(*args, **kwargs)
            data = reply.json.return_value.get("data", {})
            if "indexers" in data:
                data["indexers"] = [row if row["id"] == A else broken for row in data["indexers"]]
            return reply

        subgraph.post = answer_with_a_broken_row

        with caplog.at_level(logging.ERROR):
            stake = _read(subgraph)

        assert stake.empty
        assert f"an indexer with no text id: {broken!r}" in caplog.text

    def test_a_provision_whose_indexer_has_no_id_fails_the_read(self, caplog):
        provision = {**_provision(A, 1_000_000), "indexer": None}

        with caplog.at_level(logging.ERROR):
            stake = _read(FakeSubgraph([A], [provision]))

        assert stake.empty
        assert "an indexer with no text id: None" in caplog.text

    def test_a_provision_with_an_unreadable_amount_fails_the_read_too(self, caplog):
        provision = {**_provision(A, 1_000_000), "delegatedTokens": None}

        with caplog.at_level(logging.ERROR):
            stake = _read(FakeSubgraph([A], [provision]))

        assert stake.empty
        assert "delegatedTokens as None" in caplog.text
