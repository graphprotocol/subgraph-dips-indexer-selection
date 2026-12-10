# Reviewing IISA

IISA recommends which indexers dipper should give paid indexing agreements, and at what price. A daily job scores indexers from gateway query traffic, on-chain stake and the prices indexers advertise, and pushes the scores to a service that answers dipper's selection requests. A sync-status fetcher pushes which deployments each indexer has synced and, when switched on, a freshness check every minute. IISA never signs or cancels an agreement itself, but dipper adds and cancels agreements to match its answer. The checks below come from bugs IISA has had and from rules its code depends on.

## What counts as Important

Report a finding as Important when the change could:

- recommend an indexer or price nobody intended, such as an indexer over the payer's price ceiling, one on the blocklist, one marked stale while a fresh one is left, or a price below 0 or not a number
- leave a current member out of an answer with no rule removing it, since dipper cancels the agreement of every member an answer leaves out
- score indexers from wrong or missing data with nothing in the log to say so, such as gateway messages read with the wrong field numbers, a score job and service on different versions disagreeing about a column, or measurements carried over past their age limit
- damage the cache files, stop the service starting on the files already on its volume, or prevent going back to the previous release
- let a caller without the push token change scores, sync status or freshness, or let 1 request use up the service's memory or keep `/health` from answering
- let an indexer's own word count as proof, point IISA at an address inside its own network, or write into IISA's logs unescaped
- show a secret, such as a bearer token, a gateway API key, the Redpanda credentials or the network subgraph URL, which holds an API key
- break what dipper sends or reads, such as a field of the selection request or its answer
- stop the service, the score job or the sync-status fetcher starting on a config that worked before, unless the PR says so and why
- hide a failure, such as an error that is dropped or a fallback with no warning in the log or on `/health`

A bug fix without a test that fails when the fix is taken out is Important too, unless the PR says why none is possible.

## Do not report

- What CI already checks: Ruff's lint rules, mypy, cognitive complexity over 15, test coverage of `src/` under 75%, a `uv.lock` out of date with `pyproject.toml`, an image running a different Python from `.python-version`, code importing a package its image doesn't install, and known vulnerabilities in dependencies. Its tests also check that `requirements.txt` holds a hashed version each range in `requirements.in` accepts, that base images are fixed by digest, that tests sit in the folder whose packages they run against, and that the tables in `docs/scoring.md` and the README's weights table match the code.
- Generated files: `cronjobs/compute_scores/gateway_queries_pb2.py`, `uv.lock`, `cronjobs/compute_scores/requirements.txt`, `CHANGELOG.md` and `.release-please-manifest.json`. Do report a lock change that takes a package's version down, and a `cronjobs/compute_scores/proto/gateway_queries.proto` change without the regenerated `_pb2.py` or a hand edit to the `_pb2.py`. The score job's image builds its own copy from the `.proto`, so either leaves the tests and mypy checking different messages from the ones the job reads.
- The version changes in release-please's own PRs, and the new image tags in the `chore(k8s): update cronjob image` PRs a workflow opens.
- What IISA intends: `POST /select-indexers` and `/health` taking no token, the push routes accepting anyone when `IISA_PUSH_TOKEN` is unset for local development, the members, blocklist, declines, price ceilings and expected fees taken as dipper sends them, members' sync claims counted without a check and every claim taken on trust when no sync-check gateway is set, the `graph-attestation` header's presence counted as the indexer's signature, stale indexers filling places no fresh one can, freshness left out on a chain where its checks can't be trusted, score runs that carry over earlier measurements or go without GeoIP, stake or measured quality and warn that they did, stake-to-fees left out when no indexer that sets the scale has a stake reading or a stake-to-fees ratio above the contract minimum, and selection records kept only in memory. Report a PR that widens one of these.

## Always check

The checks below take the risks above in the same order, then cover documentation, fixes and this file.

**Prices.** An indexer without a price for the chain is left out, and so is one whose price on either measure is unreadable, below 0 or not a number, since it would otherwise score as the cheapest. A missing per-entity price passes, as it is offered as 0. Selection and `GET /dips-indexers` run the same checks, `_filter_by_price`, and the price returned for a picked indexer is the one it was checked against.

**Who can be picked.** A blocklisted indexer is never picked, and a member on the blocklist leaves. An indexer with a pending agreement on any deployment, or that declined this one, gets no new place, but a member that declined stays. A stale candidate never replaces a member and fills only places no fresh candidate can. Addresses in a request match in any letter case.

**Members dipper would cancel.** Dipper cancels the agreement of every member an answer leaves out. So a member leaves only by a rule meant to remove it: the blocklist, a failed price check, a replacement or a smaller `num_candidates`. A member with no score row or no DIPs info stays, since a failed price probe looks the same. A failure answers with an error status, never with an empty or shorter group.

**Scores.** An indexer with no uptime, success rate, latency or stake reading scores 0 on it, never a neutral value. A measure scaled across candidates is scaled only across those the request can keep or pick. In stake-to-fees, an indexer outside the group counts its own prices for this agreement, never the payer's ceiling, and a member counts dipper's DIPs fees figure with nothing added, since that figure already holds this agreement. Only the best ratio counts this agreement at the dearest fee among the indexers that set the scale, so a tiny price cannot push the others' scores down. `GET /scores/weighted` and `POST /get-score` give an indexer the same score, and a selection record reads its numbers from the table selection ranked on, rather than working them out again.

**What the score job pushes.** The score job and the service ship as separate images that roll out at different times, the job's through a `chore(k8s): update cronjob image` PR and the service's through a release. So a change to the pushed columns works while either side still runs its previous version. The service refuses a push missing a column in `REQUIRED_SCORE_COLUMNS`, but skips each price and chain check whose column is missing, and all of them without `dips_info_available`, so renaming or dropping a DIPs column turns those checks off without an error. `gateway_queries.proto` is copied by hand from the gateway's message definitions in titorelli, so a changed field number names the titorelli change it follows.

**Degraded runs.** Stake and quality from an earlier run are reused only while under 60 hours old (`REUSE_LIMIT`), and a run that publishes less than full scores says so in a warning. A run that can't read indexer URLs pushes no scores, and a fetcher cycle that can't read allocations pushes no sync status. 1 bad gateway message or indexer reply costs only that message or that indexer, never the run.

**Pushes and the cache files.** Each push is checked in full before it touches disk, and written with `_atomic_write_json` under the same lock as its swap into memory, so overlapping pushes can't leave the file and memory disagreeing. A freshness minute at or before the last one applied changes nothing, so a retried push can't count twice. A freshness file the service can't read at startup is moved aside, not lost, and the bucket only ever gets a scores file the service could load. A change to a cache file's format still loads the files the previous release wrote, and the previous release can still load what the new one writes, so a rollback works.

**Tokens and limits.** Routes that change state take the push token, and routes that read take either token. Of the service's own routes, only `POST /select-indexers` and `/health` take none. `_BodyLimit` checks a request's token and size before reading its body, so a new route with a body gets its own entry in `_BODY_ROUTES`. The selection route takes no token, so each list or map in `SelectionRequest` has a length limit, and selection runs on `_SELECTION_WORKER`, off the event loop, so `/health` keeps answering.

**Anything indexers control.** Every call to a URL an indexer registers follows `AddressRule`, redirects included, and is added to `tests/cronjob/test_indexer_calls_are_checked.py`. Replies are read through `read_reply_body` with a size limit, and every call has a time limit. Text an indexer wrote reaches a log line only through `for_log`, `url_for_log` or `error_for_log` in the job and fetcher, or `_log_safe` in the service. An indexer's word is not proof: a sync claim counts only with an active allocation behind it, and an answer through the gateway counts as the indexer's only with the `graph-attestation` header.

**Local-network settings.** `INDEXER_URLS_ALLOW_PRIVATE_ADDRESSES` stays unset and `IISA_REQUIRE_PUSH_TOKEN` stays `true` in `k8s/`, and no other setting or code path has their effect.

**Secrets.** The bearer tokens, the gateway API keys, the Redpanda credentials and the network subgraph URL never reach a log line, an error, a `/health` body or a selection record. Text that may hold the subgraph URL goes through `redact_url` first.

**Dipper's side.** Dipper's `dipper-iisa` crate builds `SelectionRequest` and reads `SelectionResponse` and `DipsIndexersResponse` by hand. `SelectionRequest` refuses fields it doesn't know, so removing or renaming a field dipper sends fails every selection, and so does a new required field until dipper sends it. A PR that changes a field's name, type, unit or meaning says what changes in dipper.

**Kubernetes.** The service runs as 1 replica with 1 worker and the `Recreate` strategy, since its cache volume attaches to 1 node at a time and the push locks and selection records hold only within 1 process. `k8s/networkpolicy.yaml` lets only dipper, the score job and the fetcher reach the service, and the fetcher's egress policy keeps it off private addresses. The score job's run limit stays twice its attempt limit, as `k8s/README.md` explains.

**Config.** A required setting that is missing, or any setting out of range, stops the service, job or fetcher at startup with an error naming it, as `Settings` and `validate_configuration` do, rather than falling back quietly. A new setting appears in the `k8s/` manifest that uses it, or in `k8s/README.md` when a secret holds it.

**Visible failures.** IISA has no metrics, so an operator sees a failure only in the log or in a `/health` answer. A fallback or skipped step logs a warning naming what was lost, and a warning that would repeat on every request goes through `LogLimit`.

**Documentation.** `README.md`, `docs/scoring.md` and `k8s/README.md` state figures, thresholds and settings in their prose. A PR that changes one updates every place it is stated, since the tests check only the tables.

**Fixes.** A fix removes the cause instead of working around it. If the same weakness exists elsewhere in IISA, such as in both the score job and the fetcher, name the place.

**This file.** A PR that renames or removes a type, function, setting or file named here updates this file too, since a check on a name that no longer exists finds nothing.

## Evidence

Cite the file and line behind each finding. One about how the code behaves also names the input or order of events that causes the failure, and is left out if you can't name it. Before reporting it, check that the caller, a limit in `SelectionRequest`, the price checks or a fallback in the score job doesn't already cover it. One about missing documentation, comments, tests or example config only has to name what is missing and where.
