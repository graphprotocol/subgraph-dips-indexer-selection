# How an indexer is scored

When IISA picks indexers for a deployment, it gives every candidate a total score between 0 and 1 and prefers the higher totals. This page sets out how that total is worked out, for anyone who would rather check the maths than read the code. Tests check the page against the code: the factors in the equation for the total, the weights in the equations for quality and value, every row of the constants table in the last section, the latency and stake-to-fees tables and the worked example's table. The prose is not checked, so a figure written only in a sentence, such as the 0.85 in the cut-offs section or the sums written out under the worked example, could fall out of date unnoticed.

## The formula

The total is the product of 5 factors, each between 0 and 1:

$$
\text{total} = U \times F \times Q \times V \times K
$$

$U$ is uptime, $F$ is freshness, $Q$ is quality, $V$ is value and $K$ is stake-to-fees. Quality and value are each a weighted average of smaller parts:

$$
Q = 0.2 \, S + 0.8 \, L
$$

$$
V = 0.8 \, P + 0.2 \, E
$$

$S$ is success rate and $L$ is latency. $P$ is the price per 30 days and $E$ is the price per billion entities.

Multiplying rather than adding is what makes an indexer earn its place on every front at once. An indexer that is down, or serving stale data, scores 0 however cheap or fast it is, because a 0 on uptime or freshness makes the whole product 0. So does an indexer whose stake is too small for the fees it would handle, since stake-to-fees is a factor of its own. Inside quality and value the parts are added, so a weak part only pulls that factor down: an indexer with a latency score of 0 still keeps 20% of its quality from its success rate. No factor is raised to a further power. Products run lower than sums, so a good indexer totals about 0.5 rather than about 0.9. It reaches even that only with the best stake-to-fees ratio among the candidates, as the worked example below shows.

## Uptime, U

Uptime is the share of the observed window in which the indexer was available, raised to the 6th power:

$$
U = u^{6}
$$

The power spreads out indexers that all look good: 99% uptime scores about 0.94, 95% about 0.74, 90% about 0.53 and 80% about 0.26. An indexer's score depends only on its own uptime, never on the other candidates'.

Uptime is measured on each chain the indexer serves. On a chain where it answered fewer than 10,000 queries in the window, its value there is blended with its average over all its chains: with $n$ queries on the chain, the chain's own value counts with weight $n / (n + 250)$ and the average makes up the rest. Selection uses the request chain's value where there is one, and the overall average otherwise. An indexer with no uptime data scores 0, since indexers have to prove themselves.

## Freshness, F

Freshness is the share of the last 28 days of freshness checks the indexer passed on the request's chain, taken over at least 10,080 checks (7 days of minutes, so a newcomer can't score 1 on a good hour), raised to the 6th power:

$$
F = \left( \frac{\text{passed}}{\max(\text{counted},\ 10{,}080)} \right)^{6}
$$

On a chain with at least 7 days of checks, an indexer with no record there scores 0. Freshness is left out, which counts as $F = 1$, wherever it can't be trusted to tell indexers apart: on a chain whose checks cover less than 7 days or that has none, on a chain exempt from freshness, and on a chain where no check has passed or failed within the age limit (as when the prober stops or the gateway is down).

## Quality, Q

Success rate is scored like uptime, as the share of the indexer's queries that returned a usable result, raised to the 6th power and blended across chains the same way: $S = s^{6}$.

Latency is scored on a fixed curve of the indexer's latency in milliseconds:

$$
L = \max\left(0.001,\ \frac{1 + e^{(0 - 250)/80}}{1 + e^{(\text{ms} - 250)/80}}\right)
$$

The curve has the shape of the gateway's own latency score, made steeper: it is 1 at 0 ms, falls fastest around its midpoint of 250 ms, and its width of 80 ms sets how quickly. A measured latency never scores below the floor of 0.001.

| Latency | Score |
| --- | --- |
| 0 ms | 1.000 |
| 50 ms | 0.965 |
| 120 ms | 0.872 |
| 250 ms | 0.522 |
| 400 ms | 0.139 |
| 500 ms | 0.044 |
| 1,000 ms | 0.001 |

The daily score job works out each indexer's latency from real gateway traffic. Its regression gives each indexer's gap to the median indexer, which accounts for how far away the indexer is and for the queries it was sent, plus a margin of 1.5 standard errors so that an estimate backed by little data looks slower. Adding the median indexer's own latency to that gap gives the indexer's latency in milliseconds, never below 0. The median indexer's latency is the median response time once each query's own indexer gap is taken out, since the median query alone would lean towards the fast indexers the gateway sends most queries to. An indexer without a latency scores 0. Scores with no latency in milliseconds at all, as from a score job run without GeoIP, a degraded run or a job older than the measure, keep the job's own latency score, scaled across every indexer the job measured, and the service logs a warning while they do.

## Value, V

$P$, the price per 30 days on the request's chain, scores $1 - \text{price} / \text{ceiling}$, where the ceiling is the most the payer will pay, `max_grt_per_30_days` in the request. Without a ceiling the highest price among the candidates takes its place.

$E$, the price per billion entities, scores the same way against the payer's per-entity ceiling, `max_grt_per_billion_entities_per_30_days`, held between 0 and 1, so a price at the ceiling scores 0. Without a ceiling the highest per-entity price among the candidates takes its place.

## Stake-to-fees, K

Stake-to-fees sets the stake the contract counts for an indexer against the fees it would be handling if it won this agreement. The stake-to-fees ratio is:

$$
\text{stake-to-fees ratio} = \frac{\text{stake}}{\text{28-day query fees} + \text{DIPs fees held} + \text{this agreement's fee}}
$$

Stake is what the contract counts before it lets the indexer collect fees through SubgraphService, the data service indexers serve subgraphs through, as the score job last read it from the network subgraph. It is the indexer's own stake in its provision to SubgraphService, plus the stake delegated to that provision as far as the contract lets delegation count:

$$
\text{own stake} = \text{provision tokens} - \text{provision tokens thawing}
$$

$$
\text{stake} = \text{own stake} + \min(\text{delegated tokens} - \text{delegated tokens thawing},\ \text{delegation ratio} \times \text{own stake})
$$

Delegation counts only up to the delegation ratio times the indexer's own stake. The ratio is the one SubgraphService sets, and the score job reads it from the network subgraph along with the stake. Tokens that are thawing, which their owner has asked to take out, do not count on either side. With a delegation ratio of 16, an indexer with 1,000,000 GRT provisioned, 100,000 of it thawing, has 900,000 GRT of its own stake, so up to 14,400,000 GRT of delegation counts: if 19,000,000 GRT is delegated to it and not thawing, its stake is 15,300,000 GRT. An indexer with no provision to SubgraphService cannot collect fees through it, so its stake is 0.

This is the contract's count of what stands behind an indexer's fees, not a measure of what the indexer can lose. Delegated stake can be slashed only while the network has delegation slashing switched on, and nothing here reads that switch.

The score job pushes stake in wei, of which 10^18 make 1 GRT, and the service reads it in GRT, as every fee in the ratio is in GRT. It goes out as `counted_stake`, and for now also as `last_known_slashable_stake`, the name the job used before, since the job and the service are updated at different times. The service reads that name only from scores without `counted_stake`, such as those an earlier job pushed. An earlier job's figure is the indexer's own stake less locked tokens, with no delegation, so the ratio leaves delegation out until the job is updated. The 28-day query fees are what the indexer earned for queries over the score job's window. They come from our own gateways' query log, so fees paid by a gateway that does not write to it are not counted. DIPs fees held are what the indexer already earns from its other agreements, in GRT per 28 days, which dipper sends with the request as `optimistic_dips_fees`; an indexer the request does not name holds 0.

This agreement's fee is what the agreement being placed would pay a candidate over 28 days at its own prices, which are the prices dipper offers it:

$$
\text{this agreement's fee} = \min\left(\text{base price} + \text{entity price} \times \frac{\text{latest\_entity\_count}}{10^9},\ \text{max\_agreement\_grt\_per\_30\_days}\right) \times \frac{28}{30}
$$

The base price is the candidate's own price per 30 days on the request's chain, and the entity price its own price per billion entities per 30 days. `latest_entity_count` is the entity count in the newest claim any indexer was paid on for this deployment, which dipper sends with the request. Without it, as on a deployment nobody has been paid on yet, only the base price counts, so a candidate asking little base price and much per entity looks cheaper there until the first payment. `max_agreement_grt_per_30_days` is the cap dipper writes into every agreement, which the contract holds each payment to; without it nothing holds the fee. A candidate that asks less counts less here, since it would really be paid less and needs less stake behind those fees.

Dipper's figure for an indexer already in this deployment's group holds this agreement at the price it is really paid, so a member's fees are its query fees plus its DIPs fees held, with nothing added. For everyone else this agreement's fee is added on top.

The ratio is scored on a log scale that runs from the contract minimum stake-to-fees ratio, $m$, up to the best ratio among the indexers the request can keep or pick:

$$
K = \frac{\log(\text{ratio} / m)}{\log(\text{best ratio} / m)}
$$

held between 0 and 1. The contract minimum stake-to-fees ratio is SubgraphService's own, which the score job reads with the stake and sends with the scores as `contract_minimum_stake_to_fees_ratio`. It is 10 today. Scores without it, such as those a job older than the field pushed, are scored from 10, and the service logs a warning at most once every 10 minutes. A ratio at or below it scores 0, the best ratio scores 1, and each multiple of 10 in between is worth the same step. With a best ratio of 10,000:

| Stake-to-fees ratio | Score |
| --- | --- |
| 10 | 0.000 |
| 50 | 0.233 |
| 100 | 0.333 |
| 1,000 | 0.667 |
| 10,000 | 1.000 |

The best ratio counts this agreement at the dearest fee among the indexers that set the scale, not at each one's own. Each indexer is still scored at its own price, so one asking less scores higher, up to 1. But asking a tiny price, or nothing, cannot raise the best ratio and push everyone else's score down. Dipper's figure for a member already holds this agreement at the price it is paid, which can differ from what the member asks today. So up to its own fee is taken out of that figure, and the dearest fee put in its place. When no ratio at the dearest fee is above the contract minimum, the best ratio at the indexers' own prices is used instead.

An indexer the request cannot keep or pick, such as a blocked one, does not set the best ratio, and scores 1 if its own is higher. An indexer whose fees come to 0 has a ratio without limit and scores 1. Only ratios with a limit set the best ratio, and at the dearest fee its own has one, unless no indexer that sets the scale asks anything. When even the best ratio among the indexers that set the scale is at or below the contract minimum stake-to-fees ratio, the factor is left out, as set out under [When a part is missing](#when-a-part-is-missing). A ratio without limit counts as above the minimum, so the factor then stays in.

A request need not set a base price ceiling, and `GET /scores/weighted` and `POST /get-score` have no request at all. Neither changes this agreement's fee, which comes from each candidate's own prices. With no request there is no entity count, cap or group either, so on those endpoints every indexer counts its own base price.

The service takes the query fees to cover 28 days, the score job's default window. A job run over a different window, through its `NUM_DAYS` setting, would put query fees for that window beside the other 2 fees for 28 days.

## When a part is missing

Missing data is never given a neutral value: an indexer with no uptime, no success rate, no latency or no stake reading scores 0 on it. A stake of exactly 0 is a reading, and scores 0 as any stake too small does.

A factor is left out, which counts as 1, only when it cannot tell the candidates apart at all. Freshness is left out on a chain whose checks can't be trusted, as above. Stake-to-fees is left out in 2 cases: when no indexer that sets the scale has a stake reading, as after a score job run that could not read stake and had none recent enough to reuse, and when none of them has a stake-to-fees ratio above the contract minimum, as when their fees are very large beside their stake. In both, a 0 for every candidate would make every total 0 and leave selection nothing to rank by. Selection then ranks on the other 4 factors, and the service says so: it logs a warning at most once every 10 minutes that gives the reason, with the best ratio in the second case, each selection's record sets `stake_to_fees_left_out`, and the score endpoints leave `stake_to_fees` out of each chain's components. In the first case `GET /health` also reports `stake_loaded` as false. A score job run that measured nothing sends a stake of 0 with no time it was read at, and the service counts that as no reading.

## Selection's cut-offs

Selection keeps a working group stable unless something is clearly better, through 3 cut-offs. Each is a fraction of $B$, the best total among the candidates the request can pick from at that moment, because fixed numbers would bite much harder on products than they did on sums.

A group member can be replaced only when its total is under $0.15 \, B$, and only by a candidate whose total beats it by more than $0.50 \, B$. Once the group has an indexer that says it has synced the deployment, another candidate that says so keeps its head start over the rest only while its total is at least $0.60 \, B$; below that it competes on its total alone. A member being replaced doesn't count here, since it is leaving: when it was the group's only synced indexer, a synced challenger gets the head start the first synced indexer always gets.

Since $B$ is the best candidate's own total, the best candidate always beats a member under $0.15 \, B$ by more than $0.85 \, B$. The margin therefore matters only when a lower candidate is tried first, as a synced one is. It also means a synced indexer that gets into a group on its claim alone is swapped out in the same selection if its total is under $0.15 \, B$.

On a chain that enforces freshness, a candidate marked stale is passed over while a fresh one is left. Once none is, the stale candidates with the best totals fill the remaining places, and for those picks $B$ is the best stale candidate's total, since they are what the pick can choose from. A stale candidate never replaces a member, so a replacement's $B$ is always the best fresh candidate's total, and with no fresh candidate left nothing is replaced.

## A worked example

2 indexers on the same chain, with the same success rate and latency:

| | Indexer A | Indexer B |
| --- | --- | --- |
| Uptime | 99.5% | 95% |
| Freshness checks passed | 99% | 90% |
| Success rate | 98% | 98% |
| Latency | 120 ms | 120 ms |
| P, price per 30 days | 0.6 | 0.9 |
| E, price per billion entities | 0.7 | 0.9 |
| Stake-to-fees ratio | 1,000 | 100 |
| U, uptime | 0.970 | 0.735 |
| F, freshness | 0.941 | 0.531 |
| Q, quality | 0.875 | 0.875 |
| V, value | 0.620 | 0.900 |
| K, stake-to-fees | 1.000 | 0.500 |
| Total | 0.496 | 0.154 |

Both have $S = 0.98^{6} = 0.886$ and $L = 0.872$, so $Q = 0.2 \times 0.886 + 0.8 \times 0.872 = 0.875$. B is the cheaper of the 2, which lifts its value to 0.900 against A's 0.620, but its 95% uptime and 90% freshness cost it far more than that. A's stake-to-fees ratio is the best, so it scores 1, and B's, a tenth of it, is halfway down the log scale to the contract minimum of 10, which halves what B had left. A totals $0.970 \times 0.941 \times 0.875 \times 0.620 \times 1.000 = 0.496$ and B $0.735 \times 0.531 \times 0.875 \times 0.900 \times 0.500 = 0.154$.

## Constants

| Constant | Code | Value |
| --- | --- | --- |
| Power uptime, success rate and freshness are raised to | `iisa.share_score.SHARE_EXPONENT` | 6 |
| Days of freshness checks kept | `iisa.freshness.HISTORY_DAYS` | 28 |
| Fewest checks a freshness share is taken over | `iisa.freshness.MIN_SCORED_MINUTES` | 10,080 |
| Queries on a chain at which its own uptime and success rate count in full | `chain_quality.FULL_WEIGHT_QUERIES` | 10,000 |
| Queries in the blend weight n / (n + 250) | `chain_quality.PRIOR_QUERIES` | 250 |
| Queries at which a chain counts in full, as `GET /scores/weighted` reports it | `iisa.indexer_selection.BLEND_FULL_WEIGHT_QUERIES` | 10,000 |
| Queries in the blend weight, as `GET /scores/weighted` reports it | `iisa.indexer_selection.BLEND_PRIOR_QUERIES` | 250 |
| Standard errors added to a latency gap | `processing.LATENCY_COEFFICIENT_STANDARD_ERROR_MULTIPLIER` | 1.5 |
| Latency curve's midpoint, in ms | `iisa.indexer_selection.LATENCY_MIDPOINT_MS` | 250 |
| Latency curve's width, in ms | `iisa.indexer_selection.LATENCY_WIDTH_MS` | 80 |
| Lowest score a measured latency gets | `iisa.indexer_selection.LATENCY_FLOOR_SCORE` | 0.001 |
| Weight of success rate in quality | `iisa.indexer_selection.QUALITY_SUCCESS_RATE_WEIGHT` | 0.2 |
| Weight of latency in quality | `iisa.indexer_selection.QUALITY_LATENCY_WEIGHT` | 0.8 |
| Weight of the price per 30 days in value | `iisa.indexer_selection.VALUE_BASE_PRICE_WEIGHT` | 0.8 |
| Weight of the price per billion entities in value | `iisa.indexer_selection.VALUE_ENTITY_PRICE_WEIGHT` | 0.2 |
| Contract minimum stake-to-fees ratio for scores that carry none | `iisa.indexer_selection.FALLBACK_CONTRACT_MINIMUM_RATIO` | 10 |
| Days of query fees in the stake-to-fees ratio | `iisa.indexer_selection.QUERY_FEE_WINDOW_DAYS` | 28 |
| Days a price is quoted for | `iisa.indexer_selection.PRICE_PERIOD_DAYS` | 30 |
| Fraction of B under which a member can be replaced | `iisa.indexer_selection.MIN_INDEXER_SCORE` | 0.15 |
| Fraction of B a replacement must beat a member by | `iisa.indexer_selection.REPLACEMENT_MARGIN` | 0.50 |
| Fraction of B a synced candidate needs to keep its head start | `iisa.indexer_selection.MIN_SYNCED_THRESHOLD` | 0.60 |
