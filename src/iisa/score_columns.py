"""Shared column-name contract between the CronJob output and the selector.

The CronJob emits scores under one set of column names; IndexerSelector reads
them under another, with a rename step bridging the two. Naming both ends here
means a column rename is one edit, not a silent mismatch split across modules.
"""

# Columns as emitted by the CronJob — the pushed payload / wire format.
INDEXER = "indexer"
COMPUTED_AT = "computed_at"
LAT_NORMALIZED_SCORE = "lat_normalized_score"
LAT_COEFFICIENT_UPPER_BOUND = "lat_coefficient_upper_bound"
# Each indexer's latency in milliseconds, pushed by jobs from this column's introduction on and
# scored as it is, with no rename.
LATENCY_MS = "latency_ms"
UPTIME_SCORE = "uptime_score"
SUCCESS_RATE = "success_rate"
# The job's own ratio of stake to query fees. Every push must still carry it, but the selector
# no longer reads it: it works the stake-to-fees factor out from counted stake and query fees,
# below, since the fees it divides by depend on the request.
STAKE_TO_FEES = "stake_to_fees"
# Counted stake in wei: what the contract counts before an indexer collects fees, its own stake
# provisioned to SubgraphService plus delegation up to the delegation ratio times that, less
# thawing tokens. Delegation counts whether or not it can be slashed.
COUNTED_STAKE = "counted_stake"
# Another name for counted stake, pushed beside COUNTED_STAKE for readers not yet moved over. The
# service reads it only from scores without COUNTED_STAKE: an earlier job's, where it is own stake
# less locked tokens with no delegation.
LAST_KNOWN_SLASHABLE_STAKE = "last_known_slashable_stake"
# SubgraphService's stake-to-fees ratio, which the job reads with the stake: the least stake the
# contract lets back each unit of fees, where the stake-to-fees factor's log scale starts.
CONTRACT_MINIMUM_RATIO = "contract_minimum_stake_to_fees_ratio"
# The indexer's query fees over the job's 28-day window in GRT, and when the job read its stake
# from the network subgraph, which is empty for a stake it never read.
TOTAL_QUERY_FEES = "total_query_fees"
STAKE_READ_AT = "stake_read_at"
DST_LAT = "dst_lat"
DST_LON = "dst_lon"
ORG = "org"

# Columns as consumed by IndexerSelector after the transform.
SEL_LATENCY_CI = "Latency Coefficient + Error Confidence Interval"
SEL_UPTIME_PERCENT = "% up_x"
SEL_AVERAGE_STATUS = "average_status"
SEL_DESTINATION_LOC = "destination_loc"
NORM_LAT_LIN_REG_COEFFICIENT = "norm_lat_lin_reg_coefficient"
# The price per 30 days on the request's chain, which the service adds before scoring.
SEL_BASE_PRICE = "base_price_per_epoch"
# The price per billion entities per 30 days, which the service adds beside it, 0 when unset.
SEL_ENTITY_PRICE = "price_per_entity"
# The stake-to-fees factor's score, which the selector always works out itself. A job's
# degraded run pushes a column of this name holding 0.5 for every indexer; it is not read.
NORM_STAKE_TO_FEES = "norm_stake_to_fees"

# Direct CronJob -> selector renames with no value change. uptime (x100) and
# location (lat,lon join) need arithmetic, so the transform handles those.
CRONJOB_TO_SELECTOR_RENAME = {
    LAT_COEFFICIENT_UPPER_BOUND: SEL_LATENCY_CI,
    SUCCESS_RATE: SEL_AVERAGE_STATUS,
    LAT_NORMALIZED_SCORE: NORM_LAT_LIN_REG_COEFFICIENT,
}
