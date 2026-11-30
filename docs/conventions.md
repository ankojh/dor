# Conventions

Read this before adding an agent, a subject, a proto field or a make target.
The plan is the source of truth for product behavior; this file is the source
of truth for how the repo is wired.

## Layout

```
cmd/dor/                 one binary: dor run --agents=all|a,b,c
internal/agents/         agent interface, Base, registry, runner, metrics, tracing,
                         the dev echo agent and the rss/gdelt/hazard fetchers
internal/bus/            embedded NATS, subjects, stream/KV, durable consumers,
                         idempotent publish
internal/decide/         decide() interface, jev client, question builders
internal/llm/            Claude client, prompts, structured outputs
internal/budget/         model token buckets, daily spend cap, shed order
internal/sources/        loader and validation for deploy/sources/sources.yaml
internal/fetch/          source adapters (RSS/Atom, GDELT, USGS, GDACS, EONET,
                         ReliefWeb), polite HTTP, robots, host budget, health
internal/record/         record mode: raw-stream writer and reader
internal/ops/            Supervisor, /ops backend, wrong-link queue
internal/geo/            GeoNames gazetteer, Photon geocoder, grid helpers
internal/store/          pgx pool, migrations runner, batch writer
migrations/              embedded up/down SQL (schema_migrations)
internal/gateway/        WebSocket gateway, snapshot, resume, /ops mount
internal/pb/dorv1/       generated Go protobuf (do not edit)
proto/dor/v1/            protobuf source
proto/testdata/          golden binaries written by the Go test
web/                     Vite + SolidJS + TypeScript
  src/worker/            data-worker entry (module worker)
  src/globe/             MapLibre + deck.gl (later)
  src/ui/                wire, panels, alerts (later)
  src/gen/               generated TypeScript protobuf (do not edit)
tools/probe/             dev publisher/counter used by test-echo-restart
tools/feedcheck/         live source verification (writes the seed-list report)
tools/replayer/          recorded-day replay at N× (M6 perf input)
tools/proto-check.sh     proto drift check used by CI
scripts/                 dev/acceptance scripts (test-echo-restart.sh)
eval/                    labelled sets, labelling CLI, eval runner
config/                  thresholds, model pins and budget YAML
deploy/docker-compose.yml  Postgres/pgvector, TEI, Photon profile
deploy/postgres/init.sql   creates the vector extension on a fresh volume
docs/                    conventions, decisions, operations (M6 runbook)
```

Empty Go packages have a `doc.go` only, so imports and ownership are fixed
before implementation.

## Commands

| Command | What it does |
| --- | --- |
| `make dev` | `docker compose up -d --wait` for Postgres and TEI, then prints status |
| `make dev-photon` | also starts Photon (profile `photon`; first start downloads Andorra) |
| `make dev-down` | stop compose services, keep volumes |
| `make dev-reset` | stop and delete compose volumes |
| `make build` | build `bin/dor`, `bin/probe` and `bin/replayer` |
| `make run` | build, load `.env` if present, then run `dor` with all agents (`AGENTS=classify,plot` selects a subset) |
| `make replay` | replay the latest recorded day at 10× (`DOR_RECORD_DIR`, `DAY`, `RATE`) |
| `make test` | `go test ./...` |
| `make test-race` | `go test -race ./...` |
| `make proto` | regenerate Go and TypeScript protobuf |
| `make proto-check` | generate into a temp tree and compare the full file set |
| `make proto-golden` | explicitly rewrite `proto/testdata` golden binaries |
| `make web-dev` | Vite dev server on 127.0.0.1:5173 |
| `make web-lint` / `web-format-check` / `web-typecheck` / `web-test` / `web-build` | web gates |
| `make test-echo-restart` | kill -9 the echo agent mid-stream and verify no duplicates |
| `make sources-check` | fetch and verify every source in the seed list (network; JSON to stdout) |
| `make ci` | exactly what `.github/workflows/ci.yml` runs |

`make ci` is the local evidence for a green CI. There is no remote yet.

## Ports

| Port | Owner |
| --- | --- |
| 4222 | embedded NATS in local mode (127.0.0.1 only) |
| 8080 | WebSocket gateway and `/ops` |
| 8091 | admin HTTP: `GET /healthz`, `GET /metrics`, `GET /ops` |
| 8090 | TEI (host) → 80 (container) |
| 5433 | Postgres + pgvector (host) → 5432 (container) |
| 2322 | Photon (profile `photon`) |
| 5173 | Vite dev server |

A Homebrew Postgres on 5432 and Redis on 6379 may already be running; do not
move Dor onto those ports.

## Environment and flags

Every flag has a `DOR_*` fallback. An explicit flag wins.

| Flag | Env | Default |
| --- | --- | --- |
| `--agents` | `DOR_AGENTS` | `all` (`none` runs the bus/admin only) |
| `--nats-url` | `DOR_NATS_URL` | empty → embedded server |
| `--nats-listen` | `DOR_NATS_LISTEN` | `127.0.0.1:4222` |
| `--nats-store` | `DOR_NATS_STORE` | `./.dor/nats` |
| `--admin-addr` | `DOR_ADMIN_ADDR` | `127.0.0.1:8091` (empty disables) |
| `--log-level` | `DOR_LOG_LEVEL` | `info` |
| `--max-ack-pending` | `DOR_MAX_ACK_PENDING` | `256` |
| `--provision` | `DOR_PROVISION` | `false` (embedded mode always provisions) |
| `--shutdown-timeout` | `DOR_SHUTDOWN_TIMEOUT` | `45s` |
| `--sources-file` | `DOR_SOURCES_FILE` | `deploy/sources/sources.yaml` |
| `--record-dir` | `DOR_RECORD_DIR` | empty → record mode off |
| `--http-user-agent` | `DOR_HTTP_USER_AGENT` | `DorBot/0.1 (+https://github.com/ankojh/dor)` |
| `--rss-shards` | `DOR_RSS_SHARDS` | `3` |
| `--rss-shard` | `DOR_RSS_SHARD` | `-1` (all shards in this process) |
| `--rss-concurrency` | `DOR_RSS_CONCURRENCY` | `8` |
| `--gdelt-file` | `DOR_GDELT_FILE` | `gkg` (`export` selects CAMEO events) |
| `--gdelt-max-items` | `DOR_GDELT_MAX_ITEMS` | `1500` |
| `--gdelt-domain-mode` | `DOR_GDELT_DOMAIN_MODE` | `open` (`allowlist` restricts to curated domains) |
| `--gdelt-extra-domains` | `DOR_GDELT_EXTRA_DOMAINS` | empty |
| `--gdelt-require-location` | `DOR_GDELT_REQUIRE_LOCATION` | `false` (`true` drops unlocated rows) |
| `--gdelt-allow-all-themes` | `DOR_GDELT_ALLOW_ALL_THEMES` | `false` (`true` bypasses theme filter) |
| `--gdelt-pace-window` | `DOR_GDELT_PACE_WINDOW` | `14m` (`0` disables drip pacing) |
| `--reliefweb-appname` | `DOR_RELIEFWEB_APPNAME` | empty (adapter disabled) |
| `--db-url` | `DOR_DATABASE_URL` | `postgres://dor:dor@127.0.0.1:5433/dor?sslmode=disable` (empty/off disables) |
| `--db-max-conns` | `DOR_DB_MAX_CONNECTIONS` | `10` |
| `--models-config` | `DOR_MODELS_CONFIG` | `config/models.yaml` |
| `--thresholds-config` | `DOR_THRESHOLDS_CONFIG` | `config/thresholds.yaml` |
| `--budget-config` | `DOR_BUDGET_CONFIG` | `config/budget.yaml` |
| `--geonames-dir` | `DOR_GEONAMES_DIR` | `./.dor/geonames` (downloaded once) |
| `--photon-url` | `DOR_PHOTON_URL` | empty (precise geocoding disabled) |
| `--tei-url` | `DOR_TEI_URL` | `http://127.0.0.1:8090` (empty disables remote embeddings) |
| `--gateway-addr` | `DOR_GATEWAY_ADDR` | `127.0.0.1:8080` |
| `--gateway-origins` | `DOR_GATEWAY_ORIGINS` | `localhost:*,127.0.0.1:*` |
| `--supervisor` | `DOR_SUPERVISOR` | `true` (in-process Supervisor and `/ops`) |
| `--supervisor-interval` | `DOR_SUPERVISOR_INTERVAL` | `2s` |
| `--supervisor-scale-lag` | `DOR_SUPERVISOR_SCALE_LAG` | `2s` |
| `--supervisor-alarm-lag` | `DOR_SUPERVISOR_ALARM_LAG` | `5s` |
| `--supervisor-alarm-for` | `DOR_SUPERVISOR_ALARM_FOR` | `1m` |
| `--supervisor-max-concurrency` | `DOR_SUPERVISOR_MAX_CONCURRENCY` | `32` |
| `--supervisor-restart-min` / `--supervisor-restart-max` | `DOR_SUPERVISOR_RESTART_MIN` / `_MAX` | `5s` / `5m` |
| `--activity-enabled` | `DOR_ACTIVITY_ENABLED` | `true` (requires the database backend) |
| `--activity-retention` | `DOR_ACTIVITY_RETENTION` | `168h` (seven days) |
| `--history-retention` | `DOR_HISTORY_RETENTION` | `168h` (seven days) |

The full Supervisor flag list and production split-process commands are in
[operations.md](operations.md).

Tracing: W3C `traceparent` travels in NATS headers. The exporter is a noop
unless `OTEL_EXPORTER_OTLP_ENDPOINT` is set, then OTLP/HTTP is used.

Logging is `log/slog` JSON on stdout. One line per event, stable keys:
`agent`, `subject`, `msg_id`, `err`, `nats_url`, `agents`.

## Local vs split processes

- Local: `./bin/dor run --agents=all` starts an embedded NATS server with
  JetStream **file** storage under `./.dor/nats`; embedded mode is the
  provisioning owner.
- Split: one process owns the bus (`--agents=none`, or an external
  `--provision`), others attach and only bind/validate:
  `./bin/dor run --agents=echo --nats-url nats://127.0.0.1:4222`.
- One process per agent in production, same binary, external NATS. Run exactly
  one provisioning owner; ordinary clients never rewrite streams or KV. They
  log a warning on a policy mismatch and keep the server policy.

`/healthz` returns 200 only when the NATS client is connected and every
requested agent is healthy. An agent that cannot report health counts as
unhealthy. The body includes per-agent terminal counts. `/metrics` is
Prometheus text format. URLs in logs and `/healthz` are redacted: configured
server components are replaced in raw, quoted and URL-normalized form, with an
authority-only fallback for arbitrary URL text. Userinfo is removed; an `@` in
a path or query is not userinfo and is preserved.

The Supervisor and `/ops` are in-process. In split mode each process supervises
only the agents it runs; the gateway/publisher process serves the primary
`http://127.0.0.1:8080/ops`, and every other process serves the same page on its
own admin address. There is no cross-process replica controller in this build.
See [operations.md](operations.md) for the production profile.

## Processing activity

Durable per-report activity answers "what actually happened to this report?"
It is additive evidence, not business state and not a replacement for `/metrics`
or `/ops` (both aggregate and process-local). Events live in Postgres
(`processing_events`, migration `0012_processing_activity`) so every pipeline
process can contribute and a gateway-only process can read the shared history.

Capture is bounded and asynchronous. The recorder keeps at most 4096 queued
events, flushes every 500 ms or 100 rows, and drops events rather than slowing
ingestion. Drops, write failures and queue depth are reported through coverage;
a recent HTTP response does not prove that a source pipeline is working.
Disabling activity (`DOR_ACTIVITY_ENABLED=false`) or running without Postgres
leaves ingestion unchanged, and the API reports unavailable/partial coverage
rather than inventing success.

What is captured:

- Handler attempt start and finish for consumer stages: `normalize`,
  `classify`, `plot`, `embed`, `cluster`, `relation`, `editor`,
  `publisher-enrich`, `publisher-story`, `publisher-alert`,
  `matcher-articles`, `matcher-stories`, `notifier` and `echo`.
- Real normalized/dropped/deduplicated dispositions, category/place/vector
  results, story assignment, committed relation add/update/remove, and actual
  editor results where the executed path observed them.
- Attempt identity includes the input message, stream domain/sequence,
  delivery and in-handler attempt, so a failure followed by a retry keeps both
  attempts and redeliveries do not duplicate semantic completions.
- Semantic relation/editor work is recorded only after its commit/publish
  point. A start without a finish (for example a process crash) stays
  `running` until retention removes it; it is never relabelled successful.

What is not captured: fetcher poll loops (RSS, GDELT, hazard) and notifier
delivery loops are aggregate producers, not per-report work. A batched
embedding/publisher operation is not attributed to an individual report
without a concrete per-report result. Earlier work performed before activity
capture started has no history; coverage explains that boundary.

Privacy allowlist: events store IDs, stages, subjects, stream coordinates,
delivery/attempt counters, measured durations, public article title/URL/source,
backend/model provenance, structured reason codes and a bounded scalar summary
(category, disposition flags, counts, confidence/strength, join/type/direction,
place/precision). Free-form `summary` keys are dropped at write time. Raw
article bodies, prompts, model responses, hidden reasoning, credentials,
headers, stack traces, local paths and notification content are never stored.
Strings and result sets are length- and limit-bounded.

Retention defaults to seven days and is configurable with
`--activity-retention` / `DOR_ACTIVITY_RETENTION`. The recorder prunes every ten
minutes in batches of up to 5000 rows (at most 20 batches per tick), so
retention does not require a table-wide scan. A cursor older than the retained
window is rejected with `410 Gone`; clients resynchronize from a fresh page.

Read API (no-store, three-second deadline, existing host/origin/session/rate
guards):

- `GET /api/activity` accepts `tail=1` (newest first page, returned in
  ascending display order), `stage`, `outcome`, `article`, `story`, `q` (title
  search, max 80 chars), `since`/`until` (RFC3339), opaque `cursor` and `limit`
  (default 50, maximum 200). Stage/outcome filters are allowlisted; malformed
  filters and cursors are rejected. Forward pages use a strict
  `(committed_at, id)` keyset, so dense activity cannot pin the cursor. A
  bounded late-commit recheck reads at most ten recent rows before the cursor
  per page (`late_recheck_limit`); repeated ids are expected and clients
  deduplicate by event `id`. The five-second recheck is a tolerance, not proof
  of lossless delivery: a transaction that commits with a commit timestamp
  older than both the cursor and that window is outside the retained read
  guarantee. The response carries `server_time`, coverage, `next_cursor` and
  `has_more`.
- `GET /api/activity/articles/{id}` returns identity aliases, observed attempt
  events and semantic results for one raw or canonical article (default 200,
  maximum 500 events).
- `GET /api/activity/stories/{id}` returns the story's related events (default
  300, maximum 500).

Coverage includes availability and reason, capture start, retention hours,
recorder enabled/reason, queue depth, dropped/write-error counts and a partial
reason. Recorder counters describe the process serving the request; events
from split processes are still shared through Postgres.

## Story history

Story history answers “what did Dor record about this story at this point, and
what changed next?” It is not a replay of the source event, a causal chain, or a
claim about when an event happened. Migrations `0013_story_history` add
`story_revisions` (per-story immutable snapshots with content hashes),
`story_revision_heads` (monotonic per-story revision numbers) and
`story_relation_events` (pair lifecycle including removals). Migration
`0014_story_history_suppression` adds the revision source-membership array used
for serving-time redaction.

Writes are atomic with the business transition:

- `UpsertStories` captures the effective post-write story row, bounded place
  votes and bounded source membership. Heat ticks and no-op updates do not
  create a revision because `UpdatedAt` is excluded from the content hash.
- `UpsertStoryTexts` captures title/brief/model changes in the same transaction.
- `AssignStory` captures a membership revision when a delayed article
  assignment lands.
- `UpsertLinks` records only an applied generation-authority projection, after
  the current link row changed or disappeared. Same-generation redelivery and
  stale generations create no new event. Removals retain the pair and captured
  labels even after `links` no longer has the row.
- The first captured state is labelled `baseline`. Existing stories get one
  lazily on their first history read; it is recorded at capture time, never
  backdated to `first_seen`, `published_at` or a fabricated revision time.
  Baseline relationship rows are labelled `baseline` and do not invent a link
  creation time.

Snapshots are self-contained and bounded: at most 200 source articles and 100
place votes per revision. Truncation sets `partial` and a reason rather than
silently claiming completeness. They store public article title/URL/source,
publication time, story title/brief/provenance, category/place provenance and
captured relationship labels. They never store article bodies, prompts, model
responses, vectors, credentials or private alert content. Current
`wire_time_suppression` is applied when reading old snapshots and list
summaries, not just the source list. Serving-time redaction is conservative:

- If every captured source is currently suppressed, title, brief, category,
  place/derived evidence, change summaries, source membership and relationship
  endpoint labels are withheld; `redacted`/`redaction_reason` says why.
- If some sources are suppressed, generated/editor-derived title or brief text
  is withheld because its contribution cannot be separated; change summary
  source entries for suppressed articles are removed and marked `redacted`.
- Relationship labels are withheld when either endpoint story is currently
  fully suppressed. Captured labels are never replaced with today's title.
- The persisted revision remains immutable. Redaction is a serving policy and
  never regenerates a brief or edits history.

History pagination uses a strict `(recorded_at, kind, seq)` keyset plus a
bounded five-second/ten-event late-commit recheck (`overlap_ms`,
`late_recheck_limit`). This is a bounded catch-up contract, not proof of
lossless delivery: concurrent commits outside that window are reported through
`coverage.read_consistency`/`read_consistency_reason` as bounded. Clients
deduplicate repeated revision/event ids.

Three clocks remain distinct: article `published_at` (source), story
`first_seen`/`updated_at` (Dor observation/assignment when known), and revision
`recorded_at` (history recording; `observed_at` is present only when the
executing path supplied one).

Retention defaults to seven days (`DOR_HISTORY_RETENTION`). The pruner runs
every ten minutes in bounded 5000-row batches and keeps one baseline revision
per story plus one anchor revision/event per pair, so the retained interval has
a usable starting state without unbounded history. A cursor older than the
retained window returns `410 Gone`; a retained revision whose row was pruned
returns `revision_not_found`. A missing baseline is reported as partial
coverage, never reconstructed from publication time.

Read API (no-store, three-second deadline, existing guards):

- `GET /api/stories/{id}/history?cursor=&limit=` returns an ascending unified
  timeline of `revision` and `relation` items, `next_cursor`, `has_more`,
  coverage (availability/reason, capture start, retention, baseline,
  story presence, partial reason, bounded `read_consistency`),
  `overlap_ms`/`late_recheck_limit`, redacted summaries, and distinct
  `story_not_found`, `invalid cursor`, `410 expired cursor` and
  `cursor_expired` states. Default page size 50, maximum 200.
- `GET /api/stories/{id}/history/{revision}` returns the immutable revision
  summary, the self-contained snapshot with current suppression applied, and
  relationship state as of that revision's `recorded_at`. It also exposes
  `suppressed_articles` and relationship truncation/partial flags. Revision
  numbers are stable per story; invalid/unknown revisions return `400`/`404`
  with machine-readable error codes.

`/evolution` consumes these endpoints as a separate lazy page. It starts at the
latest retained revision (“Current” means current recorded knowledge, not a
continuous live reconstruction), freezes the selected historical snapshot, and
never reads `/api/text` or today’s story snapshot for historical content. For
Current only, it replays retained relation events so a withdrawal recorded after
the latest story revision is visible as a relationship change; historical
revisions use the server’s as-of-revision relationship state. It shows source
publication, story observation/update and revision recording clocks separately,
labels related-story links as current, and displays redacted/partial/truncated
states plus `read_consistency: bounded`. The globe remains current around this
read-only page.

## Subjects

Constants live in `internal/bus/subjects.go`. Do not type these strings
anywhere else.

| Subject | Producer → consumer |
| --- | --- |
| `article.raw` | fetchers → normalizer |
| `article.raw.priority` | hazard fetcher → normalizer (priority lane) |
| `article.clean` | normalizer → plotter/classifier/embedder |
| `article.place` | plotter → clusterer |
| `article.class` | classifier → clusterer |
| `article.vec` | embedder → clusterer |
| `story.changed.<0..15>` | clusterer/editor → relation judge/matcher |
| `link.changed` | relation judge → publisher |
| `article.placed` | clusterer → matcher |
| `match.filter.<client>` | reserved; no producer/consumer in this build |
| `match.alert` | matcher → notifier |
| `delta.out` | publisher → gateway |
| `echo.in` / `echo.out` | dev sample only |

`StoryShard(id)` is FNV-1a 32-bit of the id mod 16. Always use
`StoryChangedSubject(id)` or `StoryChangedSubjectForShard(n)`.

Streams are per domain; the full table (subjects, storage, MaxAge, MaxBytes,
dedupe) is in [decisions.md](decisions.md#bus). Summary: INGEST, ENRICH, STORY,
ALERT, DELTA, MATCH (reserved, memory), DLQ and ECHO. All use Limits retention
and `DiscardOld`; `MaxBytes` binds before `MaxAge` under load. The processing
streams use a 20 min dedupe horizon; DELTA 10 min, MATCH 2 min. No producer or
consumer uses the MATCH stream yet; client filters are handled over the
WebSocket.

Publishing always sets `Nats-Msg-Id`; an agent that can be retried must pass a
stable stage-namespaced id (for example `clean:<articleID>`). JetStream dedupe
is only a fast path inside the stream window: handlers must be idempotent by
article id, story id or link pair.

KV buckets (created by the provisioning owner):

| Bucket | TTL | Used for |
| --- | --- | --- |
| `seen` | 48 h | dedupe hashes |
| `joins` | 30 s | partial cluster joins with a deadline |
| `budgets` | 1 h | short-lived token buckets only; never daily spend counters |
| `spend` | 48 h | daily model spend, keyed by UTC day (`daily.YYYY-MM-DD`) |
| `live_state` | 48 h | hot stories/links for snapshot rebuilds |
| `source_health` | 7 d | one JSON health record per source (state, last success, counters, validators) |
| `eval_pending` | none | operator-reported wrong links waiting for an explicit agent label |

`budgets` also holds the per-host fetch token buckets (`host.<host>`, host
sanitized to the NATS key charset), shared by every replica. `seen` also holds
the fetch stage's published raw ids (`fetch.<sha256>`, 48 h) so a restart does
not republish. See `docs/sources.md` for the fetch rules and metrics and
`docs/record-format.md` for `--record-dir`.

Feed sharding is `FNV-1a(feed id) mod --rss-shards`; a replica selects one
shard with `--rss-shard`/`DOR_RSS_SHARD` (`-1` runs all shards in one process).
**Stop all replicas to change `--rss-shards`**: the shard map is stable only
for a fixed N.

## Adding an agent

1. Add a file in `internal/agents/` (e.g. `normalize.go`).
2. Build it with `NewBase`:

```go
func NewNormalizer(b *bus.Bus, m *Metrics, log *slog.Logger) (Agent, error) {
    return NewBase(b, m, log, Spec{
        Name:          "normalize",
        Durable:       "normalize",
        FilterSubject: bus.SubjectArticleRaw,
        MaxAckPending: 512,          // 0 → bus default (256)
        AckWait:       30 * time.Second,
        Concurrency:   4,            // unordered worker pool; default 1
        RetryBase:     time.Second,  // NAK backoff 1s → RetryMax (2m)
        Handle: func(ctx context.Context, msg *Message, out *Emitter) error {
            // ... produce article.clean ...
            // Return Terminal(err) for malformed/permanent failures.
            return out.Publish(ctx, bus.SubjectArticleClean, payload,
                bus.WithMsgID("clean:"+msg.ArticleID()))
        },
    })
}
```

- `FilterSubjects: []string{...}` consumes several subjects in one stream
  (`article.raw` + `article.raw.priority`, or place + class + vec).
- `Ordered: true` forces one worker/`MaxAckPending=1` and retries in place.
  Use it for `story.changed.<shard>` consumers so new never overtakes old.
  A permanent failure **must** be returned as `Terminal(err)`: a plain error is
  retried forever and, with `MaxDeliver=-1`, blocks the whole shard. Terminal
  writes the DLQ record and unblocks the next message.
- `Producer: true` + `Produce(ctx, out)` is the scheduled/fetcher shape: no
  input consumer, the loop must return on `ctx.Done()`.
- A plain handler error is retried with exponential backoff, unlimited
  (`MaxDeliver=-1`). `Terminal(err)` writes to `dlq.<agent>` with original
  subject/msg-id/error headers, waits for the PubAck, then terminates the
  input. A heartbeat starts as soon as a message is delivered—before it waits
  for a worker and through the DLQ write—so `AckWait` does not expire behind a
  saturated pool. Handler contexts are cancelled when the shutdown budget
  expires; `DrainTimeout` bounds consumer closure and worker completion.
- Shutdown stops pulling, waits for the consumer closed signal, drains queued
  callbacks and acks, then closes the bus. If the budget expires, callbacks are
  unblocked, `jobs` is still closed, workers are still joined, and the
  completion path continues in the background so `Stop` stays bounded. Do not
  do cleanup outside `Stop`.

3. Register it in `Builtins` (`echo.go` today).
4. `--agents=normalize` now selects it; `all` includes it.
5. Metrics are automatic: `dor_agent_in_total`, `dor_agent_out_total`,
   `dor_agent_errors_total`, `dor_agent_terminal_total`,
   `dor_agent_redelivered_total`,
   `dor_agent_handle_seconds{agent,outcome}` (p95 via
   `histogram_quantile(0.95, ...)`; buckets to 300 s),
   `dor_agent_queue_lag_seconds`, `dor_agent_pending`,
   `dor_agent_ack_pending`, `dor_agent_inflight`.
6. The framework extracts `traceparent` and `Dor-Article-Id` from the input and
   injects both into `out.Publish`, so one trace follows an article.
7. Add tests under `internal/agents/` using the embedded bus
   (`bus.Connect` with `ListenAddr: "127.0.0.1:0"` and `t.TempDir()`).

## Tests and local servers

Agent and bus tests use the embedded server with
`bus.Connect(... ListenAddr: "127.0.0.1:0" ...)` and `t.TempDir()` for the
store. nats-server treats `Port: 0` as "use the default 4222", so `bus` probes
a free port itself before starting the server; do not pass port 0 straight to
`server.Options`. Tests must not rely on Docker or network, and `go test -race
-count=1 ./...` should stay green when packages run in parallel.

Tests must never connect to the live developer stack. Postgres integration
tests use `DOR_TEST_DATABASE_URL` with a scratch database; `store.Open` refuses
the database name `dor` from a test binary unless `DOR_ALLOW_TEST_LIVE_DB=1` is
set explicitly. Re-exec tests that spawn `dor run` pass `--db-url off` (or a
scratch DSN), `--nats-listen 127.0.0.1:0`, and scrub inherited
`DOR_DATABASE_URL`/`DOR_NATS_URL` targets so a developer's shell cannot redirect
them at live services.

## Protobuf workflow

- Source: `proto/dor/v1/dor.proto`, package `dor.v1`.
- Generated: `internal/pb/dorv1` (Go) and `web/src/gen` (TypeScript,
  protobuf-es v2). Both are committed.
- Tools are not installed globally: `@bufbuild/buf` and
  `@bufbuild/protoc-gen-es` are web dev dependencies; `protoc-gen-go` is a Go
  1.24 `tool` directive in `go.mod`.
- `make proto` regenerates in place. `make proto-check` generates into a fresh
  temp tree and compares the **full file set**, including missing and orphaned
  generated files; hand-written tests in generated directories are preserved.
  CI runs it.
- Never renumber or reuse a tag or enum value. Enum zero values keep the plan's
  names (`CATEGORY_OTHER`, `PRECISION_COUNTRY`, ...); buf lint's
  `ENUM_ZERO_VALUE_SUFFIX` rule is disabled for that.
- `internal/pb/dorv1/golden_test.go` writes fully populated binaries to
  `proto/testdata/` **only** with `go test ./internal/pb/dorv1 -update` or
  `make proto-golden`. A normal run compares and fails if the checked-in bytes
  are stale (`TestGoldenBytesAreCurrent`). `web/src/proto/golden.test.ts`
  decodes every one and checks every field. When you add a field, add it to
  both sides and update the goldens explicitly.
- NATS headers are case-sensitive. Use `bus.HeaderArticleID` and
  `bus.HeaderMsgID`; W3C trace headers are lowercase (`traceparent`) and the
  OTel propagator reads and writes them consistently. Do not hand-roll a
  header name.
- Client messages are wrapped in `ClientMessage`; server messages in
  `ServerMessage` (Snapshot / DeltaBatch / Resync).

## Web

Vite 7 + SolidJS 1.9 + TypeScript strict (`noUncheckedIndexedAccess`), pnpm,
ESLint flat config, Prettier, Vitest. The data worker is
`web/src/worker/index.ts`, loaded with
`new Worker(new URL("./worker/index.ts", import.meta.url), { type: "module" })`.
It owns the gateway socket, decode, resume and patch path. The old `ready`
probe is no longer posted or rendered; it remains only as a protobuf-codegen
round-trip test. Do not put data work on the main thread.

`web/src/index.tsx` switches by pathname. `/` mounts the globe app and its
socket; `/activity` and `/evolution` lazy-load separate read-only pages, so they
do not mount the globe worker or socket. Processing accepts
`/activity?article=<id>`, `/activity?story=<id>`, `stage`/`outcome`/`q` filters
and a same-origin `back` path. Story evolution accepts
`/evolution?story=<id>&revision=<n>` plus `back`; omitting `revision` means the
latest retained state. Both pages mirror selection into the URL with
`replaceState` and respect browser back/forward. The gateway does not serve web
assets. Vite dev serves the SPA fallback; an external static host must rewrite
direct `/activity` and `/evolution` requests to `/index.html` or deep-link
refresh will 404. Do not add a gateway route that pretends to host these pages.

## Docker

`make dev` starts Postgres 16 + pgvector (host 5433) and TEI serving
`BAAI/bge-small-en-v1.5` (host 8090). Photon is behind the `photon` profile
because its index is large; `make dev-photon` starts it with an Andorra extract
by default (`PHOTON_REGION` overrides). All three have healthchecks and every
published port is bound to `127.0.0.1` only.

## Models, budgets and eval (M0·3)

| Package / dir | What it owns |
| --- | --- |
| `config/` | `thresholds.yaml`, `models.yaml`, `budget.yaml` and their loaders/validators |
| `internal/decide/` | the `decide()` interface, jev client, the four question builders and the code-side combinations |
| `internal/budget/` | token buckets, the daily USD cap, the shed order and the `budget`/`spend` KV adapters |
| `internal/llm/` | Claude client, prompts, structured-output schemas and the mock Messages endpoint |
| `eval/` | candidates, labels, labelling CLI, metrics, threshold selection and the report |

`decide` and `llm` both take a budget hook and fail closed: a missing key, a
refusal, an unknown answer type or a budget denial is never a negative answer.
The report is produced by `make eval`; without keys it is the mock report and
must keep its `MOCK BACKENDS — NOT A MEASUREMENT` first line. `make llm-smoke`
verifies prompt caching live and skips without a key.

Commands added:

| Command | What it does |
| --- | --- |
| `make eval` | run classify/plot/relate/match for jev and Claude; writes `eval/report.md` and `eval/report.json` |
| `make eval-collect` | rebuild `eval/data` candidates from public RSS (network; review the diff) |
| `make eval-label` | interactive labelling; requires `LABELER=human:<name>` or `agent:<model>` |
| `make llm-smoke` | two identical Haiku calls; prints the second cache read |

KV bucket added by M0·3: `spend` (48 h TTL) for daily spend, keyed by UTC day.
`budgets` remains short-lived token buckets only.
