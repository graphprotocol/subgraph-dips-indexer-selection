"""Shared GraphQL pagination helper for querying Graph Network subgraphs.

Both the indexer discovery below and the stake read (counted_stake.py) need
cursor-based pagination over subgraph entities. This module provides a single
implementation so the pagination logic, error handling, and page-size defaults
live in one place. Indexer discovery lives here rather than in processing.py so
the sync-status fetcher can use it without loading the scoring libraries.
"""

import logging
import re
import time
from typing import Dict, List, Mapping, Optional, Set
from urllib.parse import urlparse

import requests
from tenacity import (
    before_sleep_log,
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

logger = logging.getLogger(__name__)

# Gateway URLs carry the API key in the path (https://gateway.thegraph.com/api/<key>/subgraphs/...),
# so logging the raw URL hands the key to anyone who can read the logs. Match on the route after
# the key rather than the key's format, so this keeps working if the key format changes.
_GATEWAY_API_KEY = re.compile(r"(/api/)[^/?#\s]+(?=/(?:subgraphs|deployments)/)")


def redact_url(text: str) -> str:
    """Return ``text`` with any gateway API key in a URL path replaced by ``<redacted>``."""
    return _GATEWAY_API_KEY.sub(r"\1<redacted>", text)


def subgraph_url_problem(url: str) -> Optional[str]:
    """Say what is wrong with a network subgraph URL, or None if it looks usable.

    Never repeats the URL, which can carry an API key or credentials anywhere in it.
    """
    if not url:
        return "is required"
    # urlparse quietly drops a stray newline, and requests would send that or a control character
    # such as a null byte as part of the path
    if any(char.isspace() or not char.isprintable() for char in url):
        return "contains whitespace or an invisible character"
    try:
        parsed = urlparse(url)
        host = parsed.hostname
        parsed.port  # raises on a port that isn't a number from 0 to 65535
    except ValueError:
        return "is not a valid URL"
    if parsed.scheme not in ("http", "https") or not host:
        return "must be an http(s) URL with a host"
    return None


# The gateway answers a rejected key, an unknown subgraph and an invalid query with HTTP 200 and a
# GraphQL error starting with these (its error type in edgeandnode/gateway); none clears on retry.
_PERMANENT_GATEWAY_ERRORS = ("auth error", "subgraph not found", "bad query")


class SubgraphResponseError(RuntimeError):
    """The subgraph answered, but with GraphQL errors or without the data asked for."""

    def __init__(self, message: str, *, retryable: bool = True):
        super().__init__(message)
        self.retryable = retryable


def _graphql_errors_are_permanent(errors: object) -> bool:
    """True when any error in a GraphQL ``errors`` list is one of _PERMANENT_GATEWAY_ERRORS."""
    if not isinstance(errors, list):
        return False
    messages = [str(e.get("message", "")) for e in errors if isinstance(e, dict)]
    return any(message.startswith(_PERMANENT_GATEWAY_ERRORS) for message in messages)


# Failures of the connection or the reply rather than of the request: no connection, a timeout,
# a reply cut off or corrupted in transit, or a body that isn't JSON (such as a proxy's error page).
_TRANSIENT_ERRORS = (
    requests.ConnectionError,
    requests.Timeout,
    requests.exceptions.ChunkedEncodingError,
    requests.exceptions.ContentDecodingError,
    requests.exceptions.JSONDecodeError,
    ConnectionError,
)


def is_retryable_subgraph_error(error: BaseException) -> bool:
    """True for failures a retry can clear: _TRANSIENT_ERRORS, a 408, 429 or 5xx reply, or a
    SubgraphResponseError marked retryable (the gateway reports a failing indexer as a GraphQL
    error).
    A rejected key, a wrong URL or a malformed one fails the same way every time.
    """
    if isinstance(error, requests.HTTPError):
        status = error.response.status_code if error.response is not None else None
        return status is None or status in (408, 429) or status >= 500
    if isinstance(error, SubgraphResponseError):
        return error.retryable
    return isinstance(error, _TRANSIENT_ERRORS)


# Every network subgraph read retries the same way: up to 5 attempts, 2, 4, 8 then 16 seconds
# apart, and only for the failures is_retryable_subgraph_error says can clear.
retry_subgraph_read = retry(
    retry=retry_if_exception(is_retryable_subgraph_error),
    stop=stop_after_attempt(5),
    wait=wait_exponential(multiplier=2),
    before_sleep=before_sleep_log(logger, logging.WARNING),
    reraise=True,
)


def _post_query(url: str, query: str, variables: Mapping[str, object]) -> dict:
    """Send 1 GraphQL query and return its ``data``. Raises SubgraphResponseError on GraphQL
    errors or a reply without data; ``requests`` errors keep their type, with any API key
    masked, so callers can choose what to retry.
    """
    try:
        response = requests.post(
            url, json={"query": query, "variables": dict(variables)}, timeout=30
        )
        response.raise_for_status()
    except requests.RequestException as e:
        # requests writes the full URL into its error messages. Re-raise the same type so
        # callers' retry rules still match, with the key masked; "from None" keeps the
        # original error, and its unmasked message, out of any traceback a caller logs.
        raise type(e)(redact_url(str(e)), response=e.response) from None
    data = response.json()

    if "errors" in data:
        raise SubgraphResponseError(
            f"GraphQL errors: {data['errors']}",
            retryable=not _graphql_errors_are_permanent(data["errors"]),
        )

    payload = data.get("data")
    if not isinstance(payload, dict):
        raise SubgraphResponseError(f"subgraph reply has no data: {data}")
    return payload


BLOCK_NUMBER_QUERY = "{ _meta { block { number } } }"


def read_block_number(url: str) -> int:
    """The latest block of the copy of the subgraph that answers. A query that names this
    block is answered as of it, whichever copy a gateway then asks. Raises when the reply
    holds no block number.
    """
    meta = _post_query(url, BLOCK_NUMBER_QUERY, {}).get("_meta")
    block = meta.get("block") if isinstance(meta, dict) else None
    number = block.get("number") if isinstance(block, dict) else None
    if isinstance(number, bool) or not isinstance(number, int) or number < 0:
        raise SubgraphResponseError(f"subgraph reply has no block number: {meta!r:.200}")
    return number


def paginate_subgraph_query(
    url: str,
    query: str,
    entity: str = "indexers",
    page_size: int = 1000,
    variables: Optional[Mapping[str, object]] = None,
) -> List[dict]:
    """Return every ``entity`` across pages, paging on an ``id_gt`` cursor until a short page.

    ``query`` must take ``$first`` (Int!) and ``$lastId`` (String!) and order by ``id``.
    ``variables`` holds any others it takes, sent with every page. Raises as _post_query does.
    """
    last_id = ""
    all_entities: List[dict] = []
    page_num = 0

    logger.info(
        "Paginating subgraph query (entity=%s, page_size=%d) at %s",
        entity,
        page_size,
        redact_url(url),
    )

    while True:
        page_num += 1
        t0 = time.monotonic()
        paging = {"first": page_size, "lastId": last_id}
        payload = _post_query(url, query, {**(variables or {}), **paging})
        page = payload.get(entity) or []
        elapsed = time.monotonic() - t0
        logger.info(
            "Fetched page %d: %d entities in %.2fs (cumulative=%d)",
            page_num,
            len(page),
            elapsed,
            len(all_entities) + len(page),
        )

        if not page:
            break

        all_entities.extend(page)
        if len(page) < page_size:
            break
        last_id = page[-1]["id"]

    logger.info("Pagination complete: %d entities across %d page(s)", len(all_entities), page_num)
    return all_entities


INDEXER_URLS_QUERY = """
query($first: Int!, $lastId: String!) {
  indexers(first: $first, where: { id_gt: $lastId, url_not: "" }, orderBy: id) {
    id
    url
  }
}
"""


@retry_subgraph_read
def _query_indexer_urls(network_subgraph_url: str) -> Dict[str, str]:
    """Map each indexer with a URL to that URL; raise when the subgraph lists none."""
    raw_indexers = paginate_subgraph_query(
        network_subgraph_url, INDEXER_URLS_QUERY, entity="indexers"
    )
    indexer_urls = {
        indexer["id"]: indexer["url"] for indexer in raw_indexers if indexer.get("url", "")
    }
    if not indexer_urls:
        # Retried: the gateway may have served the query from an indexer that is behind.
        raise SubgraphResponseError("network subgraph returned no indexers with a URL")
    return indexer_urls


def discover_indexers_from_network_subgraph(network_subgraph_url: str) -> Dict[str, str]:
    """Return {address: url} for every indexer the network subgraph lists with a URL.
    Redpanda only sees indexers the gateway has routed to, so this lookup finds new ones.
    Raises when the URL is unset or unusable, the subgraph can't be read or it lists no one:
    without URLs every indexer fails its DIPs probe, selection picks no one and dipper
    cancels everything.
    """
    url_problem = subgraph_url_problem(network_subgraph_url)
    if url_problem:
        raise ValueError(f"GRAPH_NETWORK_SUBGRAPH_URL {url_problem}")

    all_indexers = _query_indexer_urls(network_subgraph_url)
    logger.info(f"Discovered {len(all_indexers)} indexers from network subgraph")
    return all_indexers


# Every allocation the network subgraph records as open, the newest Horizon ones and any older
# ones not yet closed alike. Its deployment is named by the same IPFS hash an indexer's /status
# reply uses.
ACTIVE_ALLOCATIONS_QUERY = """
query($first: Int!, $lastId: String!) {
  allocations(first: $first, where: { id_gt: $lastId, status: Active }, orderBy: id) {
    id
    indexer { id }
    subgraphDeployment { ipfsHash }
  }
}
"""


@retry_subgraph_read
def read_active_allocations(network_subgraph_url: str) -> Dict[str, Set[str]]:
    """Map each indexer to the deployments it has an active allocation on.

    Raises when the subgraph can't be read or lists no active allocation at all, which the
    network always has, so an empty answer means the subgraph was served from a broken copy.
    """
    allocations = paginate_subgraph_query(
        network_subgraph_url, ACTIVE_ALLOCATIONS_QUERY, entity="allocations"
    )
    allocated: Dict[str, Set[str]] = {}
    unreadable = 0
    for allocation in allocations:
        indexer = (allocation.get("indexer") or {}).get("id")
        deployment = (allocation.get("subgraphDeployment") or {}).get("ipfsHash")
        if not isinstance(indexer, str) or not isinstance(deployment, str):
            unreadable += 1
            continue
        allocated.setdefault(indexer.lower(), set()).add(deployment)
    if unreadable:
        logger.warning(
            "Skipped %d active allocations with no indexer or deployment in the network subgraph",
            unreadable,
        )
    if not allocated:
        # Retried: the gateway may have served the query from an indexer that is behind.
        raise SubgraphResponseError("network subgraph returned no active allocations")
    logger.info("Read %d active allocations held by %d indexers", len(allocations), len(allocated))
    return allocated
