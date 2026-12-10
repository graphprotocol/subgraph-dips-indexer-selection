"""Reading from the network subgraph the stake an indexer has behind the fees it collects.

It is the stake the contract counts when an indexer collects fees through SubgraphService: what
HorizonStaking.getTokensAvailable gives for the indexer's provision to SubgraphService, which the
contract checks before it locks stake against fees.

    own stake     = provision tokens - provision tokens thawing
    counted stake = own stake + min(delegated tokens - delegated tokens thawing,
                                    delegation ratio x own stake)

Delegation counts only up to SubgraphService's delegation ratio times own stake, and tokens that
are thawing, on their way out, count on neither side. The subgraph is read through a gateway,
which may answer each query from a different copy of it, some behind. So every query names the
block _meta gave, and a reply that lacks something is retried.
"""

import logging
from typing import Any, NamedTuple

from escaping import for_log
from subgraph import (
    SubgraphResponseError,
    paginate_subgraph_query,
    read_block_number,
    retry_subgraph_read,
)

logger = logging.getLogger(__name__)

# Every query names the same block, so indexers and provisions are read as they stood together.
# A newer list of indexers beside older provisions would give a new indexer a stake of 0.
# Every indexer gets a stake, so one with no provision to SubgraphService still has a row.
INDEXER_IDS_QUERY = """
query($first: Int!, $lastId: String!, $block: Int!) {
  indexers(first: $first, where: { id_gt: $lastId }, orderBy: id, block: { number: $block }) {
    id
  }
}
"""

# The subgraph sets stakeToFeesRatio from an event only SubgraphService emits and leaves it at 0
# for every other data service, which is how SubgraphService is told apart with no address set.
DATA_SERVICES_QUERY = """
query($first: Int!, $lastId: String!, $block: Int!) {
  dataServices(first: $first, where: { id_gt: $lastId }, orderBy: id, block: { number: $block }) {
    id
    delegationRatio
    stakeToFeesRatio
  }
}
"""

PROVISIONS_QUERY = """
query($first: Int!, $lastId: String!, $block: Int!, $dataService: String!) {
  provisions(
    first: $first
    where: { id_gt: $lastId, dataService: $dataService }
    orderBy: id
    block: { number: $block }
  ) {
    id
    indexer { id }
    tokensProvisioned
    tokensThawing
    delegatedTokens
    delegatedThawingTokens
  }
}
"""

# The most indexers or data services 1 log line or error names.
MOST_NAMED = 10


class StakeRead(NamedTuple):
    """Each indexer's counted stake in wei, and SubgraphService's stake-to-fees ratio: the least
    stake the contract lets back each unit of fees, which iisa scores stake-to-fees from."""

    stakes: dict[str, int]
    stake_to_fees_ratio: int


@retry_subgraph_read
def read_counted_stake(url: str) -> StakeRead:
    """Each indexer the network subgraph lists, with its counted stake in wei: 0 for one with
    no provision to SubgraphService, which cannot collect fees through it. All of it is read
    at 1 block, with SubgraphService's stake-to-fees ratio. Raises when the subgraph can't be
    read at that block, lists no indexer or no provision to SubgraphService, or doesn't give
    exactly 1 SubgraphService with a delegation ratio: each is a failed read to a caller.
    """
    at_block = {"block": read_block_number(url)}
    data_services = paginate_subgraph_query(
        url, DATA_SERVICES_QUERY, entity="dataServices", variables=at_block
    )
    service, ratio, stake_to_fees_ratio = subgraph_service(data_services)
    indexers = paginate_subgraph_query(
        url, INDEXER_IDS_QUERY, entity="indexers", variables=at_block
    )
    if not indexers:
        raise SubgraphResponseError("network subgraph returned no indexer records")
    to_service = paginate_subgraph_query(
        url, PROVISIONS_QUERY, entity="provisions", variables={**at_block, "dataService": service}
    )
    if not to_service:
        # Far likelier a copy of the subgraph that is behind than a network where no indexer can
        # collect fees, and it would give every indexer a stake of 0.
        raise SubgraphResponseError("network subgraph returned no provisions to SubgraphService")
    _warn_about_thawing_more_than_held(to_service)

    counted = {_text_id(indexer, "an indexer"): 0 for indexer in indexers}
    for provision in to_service:
        counted[_indexer_of(provision)] = counted_stake(provision, ratio)
    logger.info(
        "Read stake for %d indexers at block %d, %d with a provision to SubgraphService at %s, "
        "where delegation counts up to %d times own stake and stake must be at least %d times fees",
        len(counted),
        at_block["block"],
        len(to_service),
        for_log(service),
        ratio,
        stake_to_fees_ratio,
    )
    return StakeRead(counted, stake_to_fees_ratio)


def subgraph_service(data_services: list[dict]) -> tuple[str, int, int]:
    """SubgraphService's address, delegation ratio and stake-to-fees ratio, from the data
    services the subgraph lists. Raises, saying which, when there is not exactly 1 data service
    with a stake-to-fees ratio above 0, or when its delegation ratio is missing: a guessed ratio
    would give every indexer a stake nobody measured. A delegation ratio of 0 is real, and
    means no delegation counts.
    """
    found = [service for service in data_services if _amount(service, "stakeToFeesRatio") > 0]
    if len(found) != 1:
        names = ", ".join(for_log(service.get("id")) for service in found[:MOST_NAMED])
        raise SubgraphResponseError(
            f"the network subgraph lists {len(found)} data services with a stake-to-fees ratio "
            "above 0, where exactly 1, SubgraphService, was expected"
            + (f": {names}" if names else "")
        )
    (service,) = found
    address, ratio = service.get("id"), service.get("delegationRatio")
    if not isinstance(address, str):
        raise SubgraphResponseError(
            f"the network subgraph gave SubgraphService the id {for_log(address)}, not text"
        )
    if isinstance(ratio, bool) or not isinstance(ratio, int) or ratio < 0:
        raise SubgraphResponseError(
            f"the network subgraph gives SubgraphService, at {for_log(address)}, a delegation "
            f"ratio of {for_log(ratio)}, where a whole number of 0 or more was expected"
        )
    return address, ratio, _amount(service, "stakeToFeesRatio")


def counted_stake(provision: dict, delegation_ratio: int) -> int:
    """The stake 1 provision counts for, in wei (see the module's formula). A side with more
    tokens thawing than it holds counts as 0.
    """
    own = max(_available(provision, "tokensProvisioned", "tokensThawing"), 0)
    delegated = max(_available(provision, "delegatedTokens", "delegatedThawingTokens"), 0)
    return own + min(delegated, delegation_ratio * own)


def _available(provision: dict, held: str, thawing: str) -> int:
    """What 1 side of a provision holds less what is thawing from it, below 0 when the subgraph
    has more thawing than held."""
    return _amount(provision, held) - _amount(provision, thawing)


def _warn_about_thawing_more_than_held(provisions: list[dict]) -> None:
    """Warn when the subgraph has more tokens thawing from a provision than the provision
    holds. The contract never allows it, but the subgraph does not lower thawing tokens after
    a slash, so its figures can drift apart.
    """
    odd = [
        for_log(_indexer_of(provision))
        for provision in provisions
        if _available(provision, "tokensProvisioned", "tokensThawing") < 0
        or _available(provision, "delegatedTokens", "delegatedThawingTokens") < 0
    ]
    if odd:
        logger.warning(
            "%d provision(s) to SubgraphService have more tokens thawing than they hold in the "
            "network subgraph, own or delegated, so that side counts as 0 stake. Indexers: %s",
            len(odd),
            ", ".join(odd[:MOST_NAMED]) + (" and others" if len(odd) > MOST_NAMED else ""),
        )


def _amount(entity: dict, field: str) -> int:
    """A whole number of 0 or more the subgraph gives as text, such as an amount in wei. Raises
    when it is anything else, so a broken reply fails the read rather than moving a stake.
    """
    value: Any = entity.get(field)
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        return int(value)
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    raise SubgraphResponseError(
        f"the network subgraph gave {field} as {for_log(value)} for {for_log(entity.get('id'))}, "
        "where a whole number of 0 or more was expected"
    )


def _indexer_of(provision: dict) -> str:
    """The id of the indexer a provision belongs to; raises when it has none."""
    return _text_id(
        provision.get("indexer"), f"provision {for_log(provision.get('id'))} an indexer"
    )


def _text_id(entity: object, what: str) -> str:
    """The id the subgraph gave an entity. Raises when it is not text, since turned into text
    a missing id would be pushed as a row for an indexer named None.
    """
    entity_id = entity.get("id") if isinstance(entity, dict) else None
    if not isinstance(entity_id, str):
        raise SubgraphResponseError(
            f"the network subgraph gave {what} with no text id: {for_log(entity)}"
        )
    return entity_id
