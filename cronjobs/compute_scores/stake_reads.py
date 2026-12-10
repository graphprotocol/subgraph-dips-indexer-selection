"""When each run read stake from the network subgraph, and reusing an earlier run's reading.

A stake answer is indexed by indexer and holds the stake counted_stake reads, the query fees
from the replay, their ratio, and the time the stake was read, which the scores carry to iisa.
When a run cannot read stake it may reuse what an earlier run read: stake and fees barely move
in a day, so a reading a day or 2 old is closer to the truth than leaving the heaviest
selection signal the same for every indexer.
"""

import logging
import math
from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Any, Optional, Union

import pandas as pd

logger = logging.getLogger(__name__)

# Counted stake in wei, as read_counted_stake reads it: own stake plus delegation the contract lets
# count, whether or not that delegation can be slashed.
COUNTED_STAKE = "counted_stake"
# Another name for counted stake, pushed too for readers not yet moved to COUNTED_STAKE. Rows from
# earlier job versions have only this name, holding own stake with no delegation, so none is reused.
LAST_KNOWN_SLASHABLE_STAKE = "last_known_slashable_stake"

# SubgraphService's stake-to-fees ratio, read with the stake, which iisa scores stake-to-fees from.
CONTRACT_MINIMUM_RATIO = "contract_minimum_stake_to_fees_ratio"

STAKE_COLUMNS = ["stake_to_fees", "total_query_fees", COUNTED_STAKE, CONTRACT_MINIMUM_RATIO]

# When the stake in a row was read from the network subgraph. Missing for an indexer whose
# stake the run does not have, and in the fallback scores, which never read stake.
STAKE_READ_AT = "stake_read_at"

# A stake reading or quality measurement may be reused while younger than this. The job runs daily
# at 09:00 UTC, so failed runs find one about 24, 48 and 72 hours old: 60 lets exactly 2 runs in a
# row reuse it, and a slow or late run does not change which.
REUSE_LIMIT = timedelta(hours=60)


def utc_now() -> datetime:
    """The current time in UTC, in 1 place so tests can set the clock the job sees."""
    return datetime.now(timezone.utc)


def no_stake() -> pd.DataFrame:
    """A stake answer with no rows, keyed by text like a real one so the merge never compares
    unlike key types.
    """
    index = pd.Index([], dtype="str", name="indexer")
    answer = pd.DataFrame(columns=STAKE_COLUMNS, index=index, dtype=float)
    answer[STAKE_READ_AT] = pd.Series(index=index, dtype="datetime64[ns, UTC]")
    return answer


def stake_to_fees(stake: pd.Series, fees: pd.Series) -> pd.Series:
    """Stake over query fees; an indexer with no fees gets NaN, not infinity."""
    return stake / fees.replace(0.0, float("nan"))


def reusable_stake(reply: Any, now: datetime) -> pd.DataFrame:
    """The stake in iisa's GET /scores reply that may still be reused at now, as a stake answer.

    A row counts only with counted stake and a read time under REUSE_LIMIT old, so the fallback
    scores, pushes without read times and an earlier job's own stake alone are never reused. A
    reused row keeps its read time, so reuse cannot chain. An indexer listed twice is left out.
    """
    rows = held_rows(reply)
    checked = [_check_row(row, now) for row in rows]
    usable = [row for row in checked if isinstance(row, dict)]
    listed = Counter(row["indexer"] for row in usable)
    usable = [row for row in usable if listed[row["indexer"]] == 1]
    left_out = Counter(reason for reason in checked if isinstance(reason, str))
    left_out["listed more than once"] = sum(count for count in listed.values() if count > 1)
    logger.info(
        "Stake iisa holds: %d of %d rows can be reused; left out: %s",
        len(usable),
        len(rows),
        ", ".join(f"{count} {reason}" for reason, count in left_out.items() if count) or "none",
    )
    return _stake_answer(usable) if usable else no_stake()


def leave_out_unread(merged: pd.DataFrame, lookup_started: datetime) -> pd.DataFrame:
    """On a run that reused an earlier stake reading, one stamped before this run's lookup
    began, leave out the indexers that have no reading. Sent with stake missing beside real
    stake, one would score 0 on stake-to-fees in iisa and so total 0: a rank nobody measured.
    So it waits for a run that reads its stake. Every row is kept when no indexer has a
    reading, as iisa then leaves stake-to-fees out, and when the lookup worked.
    """
    if STAKE_READ_AT not in merged.columns:
        return merged
    read_at = pd.to_datetime(merged[STAKE_READ_AT], utc=True)
    unread = read_at.isna()
    if not (read_at < lookup_started).any() or not unread.any():
        return merged
    left_out = merged.loc[unread, "indexer"].tolist()
    logger.warning(
        "Left %d indexer(s) out of today's scores: this run could not read stake and iisa holds "
        "no reading under %.0f hours old for them: %s",
        len(left_out),
        REUSE_LIMIT.total_seconds() / 3600,
        ", ".join(left_out[:10]) + (" and others" if len(left_out) > 10 else ""),
    )
    return merged[~unread].reset_index(drop=True)


def held_rows(reply: Any) -> list[dict]:
    """The rows of a GET /scores reply, or none when the reply is not shaped like one."""
    records = reply.get("scores") if isinstance(reply, dict) else None
    if not isinstance(records, list):
        return []
    return [row for row in records if isinstance(row, dict)]


def _stake_answer(rows: list[dict]) -> pd.DataFrame:
    """A stake answer from checked rows, with the ratio worked out again from stake and fees."""
    answer = pd.DataFrame(rows).set_index("indexer")
    answer.index = answer.index.astype("str")
    answer["stake_to_fees"] = stake_to_fees(answer[COUNTED_STAKE], answer["total_query_fees"])
    answer[STAKE_READ_AT] = pd.to_datetime(answer[STAKE_READ_AT], utc=True)
    return answer[[*STAKE_COLUMNS, STAKE_READ_AT]]


def _check_row(row: dict, now: datetime) -> Union[dict, str]:
    """The parts of 1 held row a run may reuse, or why it may not."""
    indexer = row.get("indexer")
    if COUNTED_STAKE not in row:
        return "from a job that predates counted stake"
    read_at = read_time(row.get(STAKE_READ_AT))
    stake = _amount(row.get(COUNTED_STAKE))
    fees = _amount(row.get("total_query_fees"))
    if read_at is None:
        return "without a read time"
    if not timedelta(0) <= now - read_at < REUSE_LIMIT:
        return "read too long ago or in the future"
    if not isinstance(indexer, str) or stake is None or fees is None:
        return "with an unreadable indexer, stake or fees"
    # A row from a job before the minimum was sent has none, and iisa then uses its own.
    return {
        "indexer": indexer,
        COUNTED_STAKE: stake,
        "total_query_fees": fees,
        CONTRACT_MINIMUM_RATIO: _amount(row.get(CONTRACT_MINIMUM_RATIO)) or None,
        STAKE_READ_AT: read_at,
    }


def read_time(value: Any) -> Optional[datetime]:
    """A read time as the job writes it, ISO text; anything else is not a read time."""
    if not isinstance(value, str):
        return None
    parsed = pd.to_datetime(value, utc=True, errors="coerce")
    return None if pd.isna(parsed) else parsed.to_pydatetime()


def _amount(value: Any) -> Optional[float]:
    """A stake or fee amount: a finite number of at least 0, or None."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) and number >= 0 else None
