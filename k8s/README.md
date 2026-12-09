# Kubernetes Deployment

Kubernetes manifests for the IISA (Indexing Indexer Selection Algorithm) service,
its daily score-computation job and its hourly sync-status fetcher.

## Files

- `score-computation-cronjob.yaml` - the namespace plus the daily CronJob that computes indexer scores
- `sync-status-fetcher.yaml` - the always-on fetcher that pushes which deployments each indexer has synced
- `deployment.yaml` - the IISA HTTP service, with health probes and resource limits
- `service.yaml` - internal ClusterIP service on port 8080
- `iisa-scores-cache-pvc.yaml` - the service's own cache volume for pushed scores and sync status
- `networkpolicy.yaml` - restricts ingress to dipper, the score-computation job and the sync-status fetcher
- `sync-status-fetcher-egress.yaml` - limits the fetcher to DNS, IISA and public addresses
- `kustomization.yaml` - bundles the manifests above for `kubectl apply -k`

## How it fits together

The CronJob runs once a day. It replays gateway query data from Redpanda and reads
indexer stake from the Graph Network subgraph, computes each indexer's scores, and
POSTs them to the IISA service. The stake is what counts when an indexer collects fees
through SubgraphService: its own stake in its provision to SubgraphService plus
delegation up to SubgraphService's delegation ratio times its own stake, without
tokens that are thawing. The job needs no address for SubgraphService: it is the 1
data service in the subgraph with a stake-to-fees ratio set. A subgraph that does not
list exactly 1 such data service with a delegation ratio counts as a failed stake
read, as the job never guesses the ratio.

When the stake read fails, the job reads the scores the service holds and reuses each
indexer's stake and fees from them if they were read less than 60 hours ago, so 2
failed days in a row can reuse a reading and a third cannot. An indexer with no such
reading is left out that day, since stake sent as missing beside real stake would
score 0 on stake-to-fees and so total 0, a rank nobody measured; if no indexer has
one, all stay in, with stake missing for all alike, and the service leaves
stake-to-fees out of its scores.

When the replay itself fails, the run has no quality scores of its own. It still reads
today's prices and indexer list, and carries each indexer's quality, stake and fees
over from the scores the service holds, if both were measured less than 60 hours ago.
An indexer with nothing recent is left out until a run measures it. Only when nothing
can be carried over does the run push the fallback scores, which give every indexer
the same quality. The scores record when each indexer's stake was read and its quality
measured, and the run's log ends with a warning saying what it reused or carried over.

The sync-status fetcher runs all the time, from the CronJob's image. Every hour it reads
indexer URLs from the Graph Network subgraph, asks each indexer's `/status` which
deployments it has synced, keeps only the deployments the indexer also holds an active
allocation on, read from the same subgraph, and POSTs that snapshot to the service the
same way. If it cannot read the allocations it pushes nothing that hour. The service uses
the snapshot to prefer indexers that have already synced a deployment. Nothing is shared
on disk between them.

The IISA service answers indexer-selection requests. On startup it loads the last
scores and sync status from its own cache volume, so a restart serves the most
recent data straight away. Each push atomically rewrites that cache and swaps the
in-memory snapshot the service selects from.

## Resource requirements

The score computation replays up to four weeks of query data, so the CronJob asks
for a lot of memory; the always-on service is comparatively small.

| Workload | CPU (request / limit) | Memory (request / limit) |
|----------|-----------------------|--------------------------|
| IISA service (deployment) | 500m / 4 | 1Gi / 2Gi |
| Score-computation job | 2 / 8 | 50Gi / 50Gi |
| Sync-status fetcher (deployment) | 250m / 1 | 512Mi / 1Gi |

## Score job time limits

The CronJob never starts a run while the last one is still going, so a run that hung would
hold off every later run. 2 limits stop that, and a stopped attempt or run is marked failed.

Each attempt is stopped 4 hours after a node takes its pod, so pulling the image counts
against that limit but waiting for a node does not. A failed attempt gets 1 retry, and this
limit keeps a hung attempt from using up the time its retry needs.

The whole run, first attempt and retry together, is stopped 8 hours after Kubernetes creates
its Job. That clock starts before the first pod is scheduled, so waiting for a node, pulling
the image and the pause before a retry all count against it, as well as the time spent
running.

A normal run took about 2h24m when it was measured in April 2026, and has not been measured
again since. 4 hours gives an attempt 96 minutes more than that. When the first attempt
hangs, its retry has what is left of the 8 hours, just under 4, which covers a normal run and
the waits above. A hung run ends about 16 hours before the next one is due at 09:00 UTC, and
until a run succeeds the service keeps serving the scores it already holds. If normal runs
grow past about 3 hours, raise both limits, keeping the run's limit twice the attempt's.

## Startup behaviour

The service reads its cache file on startup, which is quick, but the probes leave
generous headroom:

- Startup probe: 30s initial delay, then up to 30 failed checks 10s apart, so about 320s in all
- Readiness probe: 90s initial delay
- Liveness probe: 120s initial delay

A rollout stops the old service pod before starting the new one, because the cache
volume can attach to only 1 node at a time. The service stops answering until the new
pod passes its readiness probe, so each rollout leaves a gap of at least 90 seconds.

The sync-status fetcher reports healthy only after its first push, which probes every
indexer, so its startup probe allows 15 minutes. It turns unhealthy again once 2 hourly
pushes in a row fail, and the liveness probe then restarts it. A restart fixes a cause
inside the pod, such as a rotated push token. If IISA or the network subgraph stays
unreachable instead, each restarted container fails its first push and then its startup
probe, so the pod shows CrashLoopBackOff and retries every 15 to 20 minutes until the cause clears. It has no readiness probe, since nothing
sends it traffic. A rollout stops the old fetcher pod before starting the new one too:
otherwise the old pod, running the old code, would keep pushing every hour for as long as
the new one could not make its first push.

## Backups

The scores and freshness files sit on 1 disk. If it is lost, selections are refused until the
score job's next daily push, and the freshness history, up to 28 days of it, is gone. Setting
`IISA_BACKUP_URL` to `gs://<bucket>/<path>` copies both files to that bucket: the scores after
each push and the freshness file every hour, each only when it changed, and the scores only
when they hold something the service could load. At startup, a file
that is missing from the volume or can't be read is restored from its copy before the service
takes requests. If the bucket can't be reached, startup stops starting new tries on a file after
about a minute, lets the one under way finish, and then starts without the copy. It also stops
copying the freshness file until the next restart, so the copy it couldn't read isn't replaced
by the history it started again from. In a test with 9 bucket addresses dropping traffic and both
files missing, that took a little over 3 minutes in all. A download that keeps arriving slowly
has no overall time limit, though, so it can take longer than the startup probe allows.
Kubernetes then restarts the container, which tries the restore again, so the service stays down
for as long as the bucket stays that slow.
Copying the freshness file also stops until the next restart when its copy was read but couldn't
be written to the volume, which isn't tried again.

The service signs in to the bucket as the pod, through Workload Identity Federation for GKE, so
the pod's Kubernetes service account needs Storage Object User (`roles/storage.objectUser`) on
the bucket. Give the deployment a service account of its own (`serviceAccountName`) first: the
score job and the sync-status fetcher run as the namespace's default one, and granting that
would let them write the copies too. Turn on object versioning with a rule that deletes old versions after 30 days, so
a bad file copied over a good one can still be got back. The pause in copying the freshness
file lasts only until the next restart, when the history the service started again from
replaces the copy; from then the older versions are the only way back to it.

`/health` says how each copy stands under `backups`: `current`, `pending` before the first copy,
`failing` when a copy or restore failed or the file is gone or unusable, or `held` while copying is
paused. `copied_at` is when this process last copied the file and `checked_at` when it last looked:
the freshness file can be up to an hour ahead of a `current` copy, and a `checked_at` much older
than that means copying has stopped. A failing copy doesn't change `status` or the 200 answer.

## Prerequisites

These secrets are created out of band and are never committed:

- `iisa-redpanda-credentials` - Redpanda bootstrap servers, SASL username and
  password, and the Graph Network subgraph URL (the URL embeds an API key). Optionally
  `FRESHNESS_GATEWAY_API_KEY`, the gateway API key the freshness prober pays its checks with.
- `iisa-push-token` - the bearer token the CronJob and the sync-status fetcher use to
  authenticate their pushes;
  the service rejects pushes without it.
- `iisa-read-token` (optional, key `IISA_READ_TOKEN`) - a bearer token that reads from the
  service but cannot push to it. Without it the service starts as before, and reads need the
  push token.
- `iisa-sync-check-gateway` (optional, keys `IISA_SYNC_CHECK_GATEWAY_URL` and
  `IISA_SYNC_CHECK_GATEWAY_API_KEY`) - the gateway's base address, such as
  `https://gateway.thegraph.com/api`, and an API key for it. With both, the service checks
  a candidate's claim to have synced a deployment before the claim can win it a place. Each
  check is 1 paid query on that key. When a selection looks for an indexer to add or swap in,
  every candidate that could be picked ahead of the rest on its claim is asked at once, up
  to 50. Indexers already in the group are never asked: their claims count as given. Without
  the secret every claim is taken on trust; with only 1 of the 2 keys the service refuses to
  start.
- `github-registry-secret` - image pull secret for the GitHub container registry.

Each caller should hold only the token it needs. The CronJob and the sync-status fetcher
push, so they hold `iisa-push-token`. Dipper only reads, from `GET /dips-indexers`, so it
should hold `iisa-read-token` and not the push token: the service accepts the read token on
every endpoint that only reads and refuses it on `POST /scores`, `POST /sync-status` and
`POST /freshness`, so whoever obtains dipper's token cannot rewrite the scores, sync status
and freshness checks that decide who is paid. Until `iisa-read-token` exists, dipper needs the push token to read. The service reads
both tokens when it starts, so a changed secret takes effect when the pod next restarts.

The CronJob also needs the `iisa-redpanda-config` ConfigMap, which each environment
supplies to choose what the job scores: `REDPANDA_TOPIC` (for example
`gateway_queries_testnet`) and `REDPANDA_GATEWAY_IDS`. If the ConfigMap or its
`REDPANDA_TOPIC` key is missing, the run fails with `REDPANDA_TOPIC is required` rather
than falling back to the mainnet `gateway_queries` topic.

The sync-status fetcher loads the same ConfigMap when it exists, for the freshness prober's
`FRESHNESS_*` settings other than its API key, because the gateway differs between networks.
The prober runs only when `FRESHNESS_PROBE_ENABLED` is `true`, `1` or `yes`, and stays off
when it is unset, `false`, `0` or `no`. Any other value, or a prober switched on with a
setting missing or out of range, stops the fetcher from starting, and with it the
sync-status pushes, so check the fetcher's log after a change. A pod reads the ConfigMap and
the secret only when it starts, so a change takes effect after
`kubectl rollout restart deployment/sync-status-fetcher` in that namespace.

Geo-location data uses MaxMind GeoLite2, downloaded into the CronJob image at build
time, so no geo API key is needed at runtime.

## Network policy

Only pods labelled `app: dipper` (the consumer), `app: iisa-score-computation`
(the daily job) or `app: iisa-sync-status-fetcher` (the hourly fetcher) may reach the
service on port 8080; all other ingress is denied.

The sync-status fetcher calls whatever URL each indexer registers on-chain, so its own
egress is limited to DNS, the IISA service and public addresses. Other pods and Services
in the cluster stay out of reach because the policy allows no pod but IISA, and the
cluster checks the destination pod even when a URL names a Service address. Private and
link-local ranges, which hold the nodes and the metadata server, are left out of the
public rule. This only takes effect on a cluster that enforces network policies.

The fetcher and the score-computation job also check each address in their own code before
they connect, on any cluster. A registered URL that names an address which is not public, a
name that resolves only to such addresses, and a redirect that leads to one are all refused:
the indexer is treated as unreachable and a warning names it. Redirects are followed 3 times
at most, and proxy settings are ignored. The job has no egress policy of its own: it also
reads from Redpanda, at an address each environment sets, which a policy would have to allow.

A local network, whose indexers sit at private addresses, sets
`INDEXER_URLS_ALLOW_PRIVATE_ADDRESSES=true` on the job and the fetcher. Nothing else should:
with it on, an indexer can point IISA at any address inside its network.

## Service discovery

dipper reaches the service through Kubernetes DNS at:

```
http://iisa:8080
```
