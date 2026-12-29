# Ingestion Service

One Go service, one process, one container. It pulls posts from whitelisted Instagram Business/Creator accounts, and turns the raw posts it collects into structured event data — ingest, filter and process are three jobs inside the same service, not three separate services. None is more important than the others; think of them as three widgets living in the same app, the way TRAILBLAZER-backend groups unrelated features under one roof.

**Write-side only.** There is no public read API. It exposes `/health` for container health checks and admin-only routes for manually triggering or inspecting a run.

## Responsibility

**Ingestion** — capturing raw data before anything is interpreted:

1. Read the IG account whitelist from `ig_sources`
2. Call Business Discovery once per account
3. Upsert the results into `ig_raw_posts`, idempotently
4. Record the outcome in `ingestion_runs`

**Filter** — deciding which raw posts are worth extracting at all:

1. Find `ig_raw_posts` where `is_event IS NULL`
2. Submit them as one Claude batch against a deliberately tiny prompt that answers one boolean
3. Write the verdict to `ig_raw_posts.is_event`
4. Record the outcome in `filter_runs`

This exists to keep the expensive prompt off posts that were never events. Without it every ad, review and thank-you post pays for the full extraction schema just to come back `is_event=false` and be discarded. A post whose request failed keeps `is_event = NULL` and is retried next run; captionless posts are settled as `false` in SQL, since there is nothing for a model to read.

**Processing** — turning raw posts into ready-to-use records:

1. Find `ig_raw_posts` where `is_event = true AND processed_at IS NULL`
2. Submit them as one Claude batch (1 post = 1 request) to classify and extract
3. Resolve the extracted venue, geocoding it the first time it is seen
4. Upsert `events`, `venues`
5. Stamp `ig_raw_posts.processed_at`
6. Record the outcome in `processing_runs`
7. Tag venues with nearby BTS/MRT stations (see below)

**Transit tagging** — the last step of every processing run, and the data behind the "near BTS/MRT" filter:

1. If `transit_stations` is empty or older than `TRANSIT_STATION_REFRESH_INTERVAL` (30 days by default), pull every Bangkok urban rail line from OpenStreetMap via Overpass (BTS, MRT, Gold, Yellow, Pink, Airport Rail Link, SRT Red) and replace the table. The same refresh rewrites `transit_links`: a `ride` link for each pair of neighbouring stops on a route (a stop with no name is skipped, so its neighbours are joined) and a `transfer` link for each pair of stations on different lines within 400 m. An answer with fewer than 100 stations is treated as broken and the stored list is kept. A refresh clears every `venues.transit_tagged_at`, so all venues are re-matched.
2. For up to `TRANSIT_VENUE_BATCH` venues with a pin and `transit_tagged_at IS NULL`, store the `TRANSIT_STATIONS_PER_VENUE` closest stations within `TRANSIT_MAX_WALK_MIN` in `venue_transit`, then stamp `transit_tagged_at`. A fresh deploy has every venue at NULL, so the first runs are the backfill.
3. Walking time comes from a self-hosted OSRM (foot profile) when `OSRM_BASE_URL` is set. Without it, it is estimated as straight-line distance x 1.3 at 80 m/min. If OSRM fails, the pass stops and the remaining venues are retried next run.

The station list can also be pulled on demand, whatever its age, with `POST /api/v1/admin/transit/trigger`. That is a separate job, recorded in `transit_runs`: no cron and no Run all starts it. It replaces the list and queues every venue; the re-matching itself still happens in the processing runs that follow (`TRANSIT_VENUE_BATCH` venues each), and venues keep their current stations until then.

Walking times can be recomputed for every venue at once, matched before or not, with `POST /api/v1/admin/walking/trigger`, for instance after turning OSRM on. It is also a separate job, recorded in `walking_runs`, and works through the venues in batches of `TRANSIT_VENUE_BATCH`. A venue that fails keeps its previous values; three failures in a row stop the run.

Failures here never fail the processing run. Core-Service decides what "near" means (`NEAR_TRANSIT_WALK_MIN`, 10 minutes).

**Food** (the food map's own job): reads sources whose `ig_sources.kind` is `food`. Normal ingestion skips those sources and Filter never sees their posts.

1. Fetch the newest `limit` posts of each active food source, as far back as asked, and store them in `ig_raw_posts`
2. Submit the unread ones as one Claude batch. Each answer is the list of shops in the post, empty when it is not about a shop
3. Store each shop and branch once in `food_places`, linked to its posts
4. Look up the mall, building or soi the shop is in, never the shop itself: OpenStreetMap hardly knows any shop. Only answers inside Bangkok count, and a main road is refused because its pin could be kilometres off
5. Tag the shops with nearby stations and copy the post images

It only runs through `POST /api/v1/admin/food/trigger`: no cron and no Run all starts it. A shop without a usable place gets no pin and waits for an admin. The same shop name twice within 50 m is merged. An admin's edits are never overwritten. A failed run can simply be started again: posts already read are not sent to Claude twice.

**Neither filter nor processing knows Instagram exists.** Their entire view of the world is "there are rows in `ig_raw_posts` waiting on me". If a future Eventpop or Zipevent ingester lands rows in the same shape, processing picks them up with no code change at all — that's why the two stay decoupled through the `ig_raw_posts` table even while living in the same process.

## Deploy

Same flow as Core-Service: Jenkins (`Jenkinsfile`, agent `aona-builder`) copies the secret file credential **`naidee-ingestion-service-prod`** to `.env`, makes sure the shared docker network exists, runs `docker compose up -d --build`, then waits for the container's `/health` check to turn healthy. No migration step: Core-Service owns the schema, so deploy Core-Service first.

The credential holds the whole `.env.example`, filled in. The ones that matter most in production:

| Variable | Notes |
|---|---|
| `DATABASE_URL` | Write-capable role. Not `localhost`: inside docker that is the container itself. |
| `IG_ACCESS_TOKEN`, `IG_USER_ID` | Instagram Graph API. |
| `ANTHROPIC_API_KEY` | Filter (when `FILTER_PROVIDER=claude`) and processing. |
| `FILTER_PROVIDER`, `TYPESAFE_API_KEY` | `TYPESAFE_API_KEY` only when `FILTER_PROVIDER=jev`. |
| `ADMIN_API_KEY` | 32+ chars. Core-Service's `INGESTION_ADMIN_API_KEY` must equal it. Empty = no admin routes. |
| `CONFIG_ENCRYPTION_KEY` | Same value as Core-Service's (admin config store). |
| `GEOCODE_USER_AGENT` | Real contact, Nominatim blocks anonymous clients. |
| `OSRM_BASE_URL` | `http://osrm:5000` when OSRM is on the same network. Empty = straight-line estimate. |
| `DOCKER_NETWORK` | Default `naidee-network`. Core-Service reaches this service at `http://naidee-ingestion-service:8082` when it is on the same network. |
| `PORT` | Ignored in docker: compose pins the container to 8082 and publishes no host port. |

### Internal only

The container publishes no port on the host and must not get a Cloudflare tunnel route. Only containers on `naidee-network` can reach it, which in practice means Core-Service at `http://naidee-ingestion-service:8082`. `/health` is checked from inside the container (Dockerfile `HEALTHCHECK`), and Jenkins reads that status with `docker inspect`.

To call it by hand on the server, go through the container:

```bash
docker exec naidee-ingestion-service wget -qO- http://127.0.0.1:8082/health
docker exec naidee-ingestion-service sh -c 'wget -qO- --header "x-api-key: $ADMIN_API_KEY" --post-data "" http://127.0.0.1:8082/api/v1/admin/ingestion/trigger'
```

The `http://localhost:8082` examples below and in `bruno/` are for running the service locally with `start.sh`.

### Optional OSRM

`docker-compose.yml` has an `osrm` service behind the `osrm` profile. Set `COMPOSE_PROFILES=osrm` in the credential to start it next to the app, with `OSRM_DATA_DIR` (absolute path is safest: `~` is the Jenkins agent user's home) holding the prepared `OSRM_DATA_FILE` (default `bangkok.osrm`, built with `osrm-extract -p /opt/foot.lua`, `osrm-partition`, `osrm-customize`). Leave the profile empty if OSRM already runs on the network as `osrm`.

## Schema ownership

This service **does not migrate the database**. Every table it touches is owned by [Core-Service](../Core-Service), which runs the Prisma migrations. Start Core-Service's `prisma migrate deploy` before booting this service.

The database user configured here needs write access only — no DDL rights.

## Layout

One binary, `cmd/ingestion-service`. The layering mirrors `blaze-backend`: **Controller → Service → Repository**, with providers for external APIs and manual dependency wiring in one readable file. Concerns that are genuinely shared (config, cron scheduler, admin auth, health check, logging, errors) are single files/packages; concerns specific to one job sit as sibling subpackages named for it (`controllers/ingestion` next to `controllers/processing`, `services/ingestion` next to `services/processing`, and so on) — never nested under a wrapping `ingestion/` or `processing/` directory.

```
cmd/ingestion-service/main.go          entrypoint: config, db, startup checks, both cron schedulers, one server, signals
internal/config/                       ONE Configurations struct + ONE Load()/validate() — everything required to boot
internal/constants/                    Environment enum
internal/logging/logger.go             TLogger (slog) with Layer enum and run_id support
internal/errors/errors.go              TError hierarchy
internal/libs/                         singletons: postgres pool, slog handler
internal/providers/instagram/          Business Discovery client + error classification
internal/providers/googlechat/         fatal-error alerting webhook
internal/providers/claude/             Message Batches clients: the extraction one and the filter gate, prompts, response decoding
internal/providers/geocode/            Nominatim client with the mandatory rate limit
internal/providers/overpass/           Overpass client: Bangkok rail stations from OpenStreetMap
internal/providers/walking/            walking time: OSRM /table, or the straight-line estimate
internal/repositories/igsource/        ig_sources queries
internal/repositories/igrawpost/       ig_raw_posts — Upsert (ingestion) + ListUnfiltered/SetIsEvent (filter) + ListUnprocessed/MarkProcessed (processing), same table
internal/repositories/ingestionrun/    ingestion_runs audit log
internal/repositories/event/           events upsert
internal/repositories/venue/           venues lookup and insert
internal/repositories/transit/         transit_stations, transit_links, venue_transit, venues.transit_tagged_at
internal/repositories/foodplace/       food_places and food_place_posts
internal/repositories/foodrun/         food_runs audit log
internal/repositories/walkingrun/      walking_runs audit log (on-demand walking recalculation)
internal/repositories/transitrun/      transit_runs audit log (on-demand station refresh)
internal/repositories/filterrun/       filter_runs audit log
internal/repositories/processingrun/   processing_runs audit log
internal/services/ingestion/           the ingestion orchestrator: worker pool, retries, counters
internal/services/filter/              the filter orchestrator: batch, poll, write is_event
internal/services/processing/          the processing orchestrator: batch, poll, apply, venues, then transit tagging
internal/services/transit/             station refresh + walking recalculation + venue-to-station matching
internal/services/food/                the food map job: fetch, batch, shops, pins, stations
internal/services/igprofile/           look up one account's name and picture, for adding a source
internal/services/system/              health check
internal/controllers/middleware.go     AuthenticateAdmin — one x-api-key check for every admin route
internal/controllers/system/           GET /health
internal/controllers/ingestion/        POST /api/v1/admin/ingestion/trigger, GET /api/v1/admin/ingestion/runs/{id}
internal/controllers/filter/           POST /api/v1/admin/filter/trigger, GET /api/v1/admin/filter/runs/{id}
internal/controllers/processing/       POST /api/v1/admin/processing/trigger, GET /api/v1/admin/processing/runs/{id}
internal/controllers/transit/          POST /api/v1/admin/transit/trigger, GET /api/v1/admin/transit/runs/{id}
internal/controllers/walking/          POST /api/v1/admin/walking/trigger, GET /api/v1/admin/walking/runs/{id}
internal/controllers/food/             POST /api/v1/admin/food/trigger, GET /api/v1/admin/food/runs/{id}
internal/controllers/igprofile/        POST /api/v1/admin/instagram/profile
internal/cron/cron.go                  IngestionCron + FilterCron + ProcessingCron — three independent schedules, one process (Asia/Bangkok)
internal/routes/routes.go              Build() — dependency wiring for the whole service, mirrors routes.ts
```

### Where this differs from the spec's suggested layout

The spec sketched `internal/instagram/`, `internal/store/`, `internal/ingest/`. Those became `internal/providers/instagram/`, `internal/repositories/*/`, and `internal/services/ingestion/` so the naming matches `blaze-backend`. The components and their responsibilities are unchanged.

Other deliberate deviations from the spec, each noted where it occurs in the code:

- **`migrations/` is gone.** Schema ownership moved to Core-Service.
- **The access token travels in an `Authorization: Bearer` header**, not the `access_token` query parameter the spec shows. The Graph API accepts both; the header keeps the token out of access logs and proxy caches.

## Configuration

Everything comes from one environment and is validated at startup — a missing variable is a boot failure with a readable message, never a silent 3am cron failure. The one exception is `IG_ACCESS_TOKEN` (see Token management). See [.env.example](.env.example).

| Env | Example | Notes |
|---|---|---|
| `DATABASE_URL` | `postgres://...` | write-capable user |
| `PORT` | `8082` | the one HTTP server |
| `HTTP_BIND_ADDRESS` | `0.0.0.0` | listen address |
| `ENV` | `local` | `local` logs as text, `dev`/`prod` as JSON |
| `IG_ACCESS_TOKEN` | `EAAG...` | long-lived token (60 days); without a working one only ingestion stops |
| `IG_USER_ID` | `1784...` | our own IG Business account |
| `IG_API_VERSION` | `v25.0` | pinned, never the default |
| `IG_MEDIA_LIMIT` | `25` | recent posts per account |
| `CRON_SCHEDULE` | `0 */6 * * *` | ingestion cron, every 6 hours |
| `WORKER_CONCURRENCY` | `3` | sources fetched in parallel |
| `RUN_ON_STARTUP` | `false` | trigger ingestion immediately on boot |
| `GOOGLE_CHAT_WEBHOOK_URL` | | optional; empty disables alerting |
| `ANTHROPIC_API_KEY` | `sk-ant-...` | Claude Message Batches API |
| `LLM_MODEL` | `claude-haiku-4-5` | |
| `LLM_MAX_TOKENS` | `500` | caps each extraction |
| `LLM_POST_LIMIT` | `5000` | posts submitted per processing run |
| `FILTER_LLM_MODEL` | `claude-haiku-4-5` | the gate model; independent of `LLM_MODEL` |
| `FILTER_LLM_MAX_TOKENS` | `50` | caps each verdict — the answer is one boolean |
| `FILTER_POST_LIMIT` | `20000` | posts submitted per filter run; higher than `LLM_POST_LIMIT` because the gate is the cheap pass |
| `FILTER_PROVIDER` | `claude` | `claude` (Message Batches) or `jev` (TypeSafe System One). Set back to `claude` to roll back |
| `TYPESAFE_API_KEY` | | required when `FILTER_PROVIDER=jev`; from the TypeSafe console |
| `TYPESAFE_BASE_URL` | `https://api.typesafe.ai` | `https://api.us.typesafe.ai` for the US-only endpoint (1.1x price) |
| `FILTER_JEV_MODEL` | `jev-1.16.0` | pinned version, not `jev-latest` (the alias moves) |
| `FILTER_JEV_THRESHOLD` | `0.5` | noul probability at or above which a post is an event. Low on purpose: processing re-checks `is_event`, so a false positive costs one extraction while a false negative loses the event |
| `FILTER_JEV_CONCURRENCY` | `8` | requests in flight; the API has no batch endpoint. Keep under the org's rate limit |
| `FILTER_JEV_REQUEST_TIMEOUT` | `30s` | per HTTP call |
| `FILTER_JEV_MAX_RETRIES` | `4` | retries on 429/529/5xx/network errors, exponential backoff; after that the post stays unjudged for the next run |
| `BATCH_POLL_INTERVAL` | `30s` | shared by the filter and processing batches |
| `BATCH_POLL_TIMEOUT` | `2h` | shared by the filter and processing batches |
| `GEOCODE_BASE_URL` | `https://nominatim.openstreetmap.org` | |
| `GEOCODE_USER_AGENT` | | required; Nominatim blocks unidentified clients |
| `GEOCODE_MIN_INTERVAL` | `1s` | |
| `VENUE_DEFAULT_RADIUS_M` | `10` | a new location this close to a venue without its own radius counts as that venue. 0 to 500; stay under 15, different places can be that close |
| `FILTER_CRON_SCHEDULE` | `*/20 * * * *` | filter cron, every 20 minutes — the gate everything else queues behind |
| `FILTER_RUN_ON_STARTUP` | `false` | trigger filter immediately on boot |
| `TRANSIT_OVERPASS_URL` | `https://overpass-api.de/api/interpreter` | station list source; User-Agent is `GEOCODE_USER_AGENT` |
| `TRANSIT_STATION_REFRESH_INTERVAL` | `720h` | how old the station list may get before the next processing run pulls it again |
| `OSRM_BASE_URL` | `http://osrm:5000` | optional; self-hosted OSRM, foot profile. Empty = straight-line estimate |
| `TRANSIT_MAX_WALK_MIN` | `30` | stations further than this walk are not stored |
| `TRANSIT_STATIONS_PER_VENUE` | `3` | closest stations kept per venue. An interchange counts once and keeps a row per line |
| `TRANSIT_VENUE_BATCH` | `500` | venues tagged per processing run |
| `PROCESSING_CRON_SCHEDULE` | `*/30 * * * *` | processing cron, every 30 minutes — independent of `CRON_SCHEDULE` |
| `PROCESSING_RUN_ON_STARTUP` | `false` | trigger processing immediately on boot |
| `ADMIN_API_KEY` | | optional; empty disables every admin route. Min 32 chars |
| `SUPABASE_URL` | | `https://<ref>.supabase.co`, where post images are copied to; empty turns copying off |
| `SUPABASE_SECRET_KEY` | | `sb_secret_...` key for that project; empty turns copying off |
| `CONFIG_ENCRYPTION_KEY` | | base64 of 32 random bytes (`openssl rand -base64 32`). Same value as core-api. Needed to read secrets saved in the admin page |
| `CONFIG_REFRESH_INTERVAL` | `1m` | how often `app_configs` is re-read; saving in the admin also reloads at once |
| `LLM_LOG_RETENTION_DAYS` | `180` | `llm_call_logs` older than this are deleted; `0` keeps everything |

### Admin config overrides

Every variable in the table above except `DATABASE_URL`, `PORT`, `HTTP_BIND_ADDRESS`, `ENV`, `ADMIN_API_KEY` and `CONFIG_ENCRYPTION_KEY` can also be set from the admin page in the website. The value in force for each key is, in order: the admin value (`app_configs`, written by core-api), then the env var, then the default above. Removing the admin value falls back to env.

- Secrets (`IG_ACCESS_TOKEN`, `ANTHROPIC_API_KEY`, `TYPESAFE_API_KEY`, `SUPABASE_SECRET_KEY`, `GOOGLE_CHAT_WEBHOOK_URL`) are stored AES-256-GCM encrypted with `CONFIG_ENCRYPTION_KEY`. Status shows them masked; the only way the env value of one leaves the service is `POST /api/v1/admin/config/secrets/{key}/sealed`, encrypted with that same key, for an admin who confirmed a reveal.
- The merged configuration must pass the same checks as at boot. A change that does not is rejected and the previous configuration stays in force; a single unusable row (bad value, secret that will not decrypt) is skipped and reported.
- Schedules move to the new cron expression without a restart. Other values apply from the next request or run, `FILTER_PROVIDER` and `OSRM_BASE_URL` included; a filter run already in flight finishes on the provider it started with. Only the `*_RUN_ON_STARTUP` flags wait for the next boot.
- The full catalog is `internal/config/overrides.go`; core-api's copy must match it.

### Run history and model call logs

- Every log line of a run (info and above) is also written to `pipeline_run_logs`, so the admin page can show a run's timeline.
- Every request in a filter or processing batch is written to `llm_call_logs`: the user message sent, the raw result line from the Batch API, the model's text, the parsed result, token usage and the prompt hash. Each system prompt version is stored once in `llm_prompts`.
- Runs record `trigger` (`cron` or `manual`) and `triggered_by` (the admin, forwarded by core-api in `x-admin-actor`).
- At boot, runs left open by a process that died are closed as `failed` with an "interrupted by restart" error.

## HTTP endpoints

All under one server, one port, one API key.

### `GET /health`

200 when the database is reachable, 503 otherwise. For container health checks only.

### `POST /api/v1/admin/ingestion/trigger`

Runs an ingestion pass on demand, for when waiting up to six hours for the next cron tick is not an option.

Guarded by the `x-api-key` header, compared against `ADMIN_API_KEY` in constant time — the same pattern `blaze-backend` uses for its admin routes, and the same key that guards the processing routes below. **If `ADMIN_API_KEY` is unset none of the admin routes are registered at all**, and a warning says so at startup.

Asynchronous by default: an ingestion pass takes far longer than a request should, so the trigger acknowledges and runs in the background.

```bash
curl -X POST http://localhost:8082/api/v1/admin/ingestion/trigger -H "x-api-key: $ADMIN_API_KEY"
```

```json
{ "run_id": 42, "status": "accepted", "message": "Ingestion run started. Watch the ingestion_runs table or the logs for the outcome." }
```

A `409` carries the `run_id` of the run already in progress.

`?post_limit=N` overrides `IG_MEDIA_LIMIT` (default 25) for just this run — how many recent posts to pull per account. Omit it (or pass 0) to use the configured default; a non-positive or non-numeric value is a `400`.

Add `?wait=true` to block until the run finishes and get the counters back. This is what makes the idempotency check easy to verify — run it twice, and `posts_new` must be `0` the second time:

```bash
curl -X POST "http://localhost:8082/api/v1/admin/ingestion/trigger?wait=true" -H "x-api-key: $ADMIN_API_KEY"
```

```json
{
  "run_id": 42,
  "status": "partial",
  "sources_total": 87,
  "sources_ok": 85,
  "sources_failed": 2,
  "posts_new": 31,
  "posts_updated": 104
}
```

| Status | Meaning |
|---|---|
| `202` | run started in the background |
| `200` | run finished (`wait=true`); the body's `status` field says how it went |
| `401` | missing or wrong `x-api-key` |
| `409` | a run is already in progress — the cron and the trigger share one run slot |
| `500` | the run could not start at all, e.g. the database was unreachable |

A finished run whose `status` is `failed` still comes back as `200`: the request succeeded, and the counters are worth reading. Only a run that never started is a `500`.

Synchronous runs are capped at 15 minutes. Both modes are cancelled on shutdown, and shutdown waits for an in-flight manual run so its `ingestion_runs` row does not stay stuck on `running`.

### `POST /api/v1/admin/pipeline/run-all`

Runs ingest, then filter, then process, each waiting for the one before. `202 {"status":"started"}`, or `409` when a Run all is already going. A step whose own job is already running is skipped. The station refresh, walking recalculation and food job below are never part of it.

### `POST /api/v1/admin/transit/trigger`

Pulls the BTS/MRT station list from Overpass now, ignoring `TRANSIT_STATION_REFRESH_INTERVAL`. `202` with a `run_id`, or `409` naming the refresh already in progress. An answer with fewer than 100 stations fails the run and keeps the stored list.

### `GET /api/v1/admin/transit/runs/{id}`

Run status (`running`, `completed`, `failed`) and `stations_fetched`, read straight from `transit_runs`.

### `POST /api/v1/admin/walking/trigger`

Recomputes the walk from every pinned venue to its nearest stations. `202` with a `run_id`, or `409` naming the run already in progress. Uses OSRM when `OSRM_BASE_URL` is set when the run starts, otherwise the straight-line estimate. Needs a stored station list.

### `GET /api/v1/admin/walking/runs/{id}`

Run status (`running`, `completed`, `partial`, `failed`), `router` (`osrm` or `haversine`), `venues_updated`, `venues_failed` and `venues_with_station`, read straight from `walking_runs`.

### `POST /api/v1/admin/food/trigger`

Starts the food job. `limit` is how many of the newest posts to read per source (default 50, at most 5000). `202` with a `run_id`, or `409` naming the run already in progress.

### `GET /api/v1/admin/food/runs/{id}`

Run status (`running`, `polling`, `completed`, `partial`, `failed`) with post and place counters, read straight from `food_runs`. `partial` means Instagram stopped answering partway: what was fetched is processed, and the next run gets the rest.

### `POST /api/v1/admin/instagram/profile?username=<name>`

Looks one account up on Instagram and copies its profile picture to our storage, for the admin page that adds sources. Writes nothing to the database; core-api does.

```json
{ "username": "bacc_bangkok", "name": "Bangkok Art and Culture Centre", "profile_image_url": "https://.../post-images/avatars/1784-3f2a9c0d1e4b.jpg" }
```

`name` is null when the account has none. `profile_image_url` is null when the picture could not be copied, or Supabase Storage is not set up. Failures carry a `code`: `422 ig_account_not_found` (no such account, or not a Business or Creator one: Instagram does not say which), `503 ig_token_rejected`, `503 ig_rate_limited`, `503 ig_unavailable`.

### `GET /api/v1/admin/pipeline/status`

Next cron fire time per step, whether a Run all is in progress, and whether Instagram can be used:

```json
"instagram_token": {
  "state": "unusable",
  "reason": "rejected",
  "code": 190,
  "message": "Error validating access token: Session has expired",
  "since": "2026-12-29T03:00:00Z",
  "checked_at": "2026-12-29T03:15:00Z"
}
```

`state` is `ok`, `unusable`, or `unknown` (not checked yet, or Instagram could not answer). `reason` is `missing`, `rejected` or `permission`. `/health` stays `200` with an unusable token, so Docker does not restart the container and a deploy does not fail.

### `GET /api/v1/admin/config/status` and `POST /api/v1/admin/config/reload`

Status lists every editable key with its source (`admin`, `env`, `default`, `unset`) and value, secrets masked to the last 4 characters. Reload re-reads `app_configs` now; `422` with the reason when the merged configuration is rejected.

### `POST /api/v1/admin/config/secrets/{key}/sealed`

The env value of one secret, encrypted with `CONFIG_ENCRYPTION_KEY`: `{ "set": true, "sealed": "v1:..." }`, or `"set": false` when the env has none. `400` for a key that is not an editable secret, `409` when `CONFIG_ENCRYPTION_KEY` is missing. core-api calls it, decrypts, and records who looked.

### `GET /api/v1/admin/ingestion/runs/{id}`

Run status and counters, read straight from `ingestion_runs`.

```bash
curl "http://localhost:8082/api/v1/admin/ingestion/runs/42" -H "x-api-key: $ADMIN_API_KEY"
```

```json
{
  "id": 42,
  "source_kind": "instagram",
  "status": "partial",
  "sources_total": 87,
  "sources_ok": 85,
  "sources_failed": 2,
  "posts_new": 31,
  "posts_updated": 104,
  "started_at": "2026-09-17T03:00:00Z",
  "finished_at": "2026-09-17T03:04:12Z",
  "error": null
}
```

### `POST /api/v1/admin/filter/trigger`

Starts a filter run on demand. `202` with a `run_id`, or `409` naming the run already in progress — same `atomic.Bool` compare-and-swap as processing, so at most one filter run is ever in flight.

```bash
curl -X POST "http://localhost:8082/api/v1/admin/filter/trigger?limit=10" -H "x-api-key: $ADMIN_API_KEY"
```

`?limit=N` overrides `FILTER_POST_LIMIT` for just this run; it must be between 1 and the Batch API's cap (100,000) or the request is a `400`. Never waits for the batch — poll the route below.

### `GET /api/v1/admin/filter/runs/{id}`

Run status and counters, read straight from `filter_runs`. `events_found` is how many of `posts_succeeded` came back `is_event = true`.

```bash
curl http://localhost:8082/api/v1/admin/filter/runs/42 -H "x-api-key: $ADMIN_API_KEY"
```

### `POST /api/v1/admin/processing/trigger`

Starts a processing run on demand. `202` with a `run_id`, or `409` naming the run already in progress — the cron and the trigger go through the same `atomic.Bool` compare-and-swap, so at most one processing run is ever in flight.

```bash
curl -X POST http://localhost:8082/api/v1/admin/processing/trigger -H "x-api-key: $ADMIN_API_KEY"
```

Add `?limit=N` to cap how many pending posts this one run submits, overriding `LLM_POST_LIMIT` for just this run — useful for a small test run without waiting on the whole backlog:

```bash
curl -X POST "http://localhost:8082/api/v1/admin/processing/trigger?limit=10" -H "x-api-key: $ADMIN_API_KEY"
```

`limit` must be between 1 and the Batch API's cap (100,000) or the request is a `400`; omit it (or pass `0`) to use `LLM_POST_LIMIT`.

Never waits for the batch — a run can take hours. Poll the route below for the outcome.

### `GET /api/v1/admin/processing/runs/{id}`

Run status and counters, read straight from `processing_runs`.

```bash
curl http://localhost:8082/api/v1/admin/processing/runs/42 -H "x-api-key: $ADMIN_API_KEY"
```

The filter cron fires every twenty minutes and the processing cron every thirty; either batch can be polled for up to two hours. Without the compare-and-swap guard above, overlapping ticks would submit the same posts twice — an overlapping cron tick is silently skipped, an overlapping manual trigger gets a `409`. This is an **in-process** guard and protects a single replica; running more than one needs `pg_try_advisory_lock` instead.

## Error handling

### Ingestion

Failures are classified into three kinds because each one demands a different response:

| Kind | Meta error codes | Response |
|---|---|---|
| **Permanent** | `24`, `110` | deactivate the source, record `last_error`, never retry |
| **Transient** | `1`, `2`, HTTP 5xx, timeouts | retry with exponential backoff, up to 3 retries |
| **Fatal** | `4`, `17`, `32` (rate limit), `190` (expired token), `10` and `200`-`299` (permission) | abort the whole run, mark it `failed`, raise an alert |

Rate limiting aborts the entire run rather than skipping one source: continuing would only collect 429s across the board and lengthen the cooldown.

Permission errors are fatal rather than permanent, which is the non-obvious one. Code `10` and the `200`-`299` block describe **our app or token**, not the account being looked up, so they fail identically for every source. Treating one as permanent would walk the whitelist deactivating healthy accounts one at a time. Note the startup token check does not catch these: the token is valid, it just lacks a scope.

Unrecognised error codes are treated as **transient**. Retrying and letting `consecutive_failures` build up is far safer than deactivating a healthy source on the first unfamiliar error.

A source that fails **5 runs in a row** is auto-deactivated, so a dead account stops burning rate-limit quota. Sources cut short by a fatal abort are explicitly exempt from that counter — otherwise a couple of rate-limited runs would deactivate an entire healthy whitelist.

### Processing

| Situation | What happens |
|---|---|
| Batch submit fails (network, auth) | run marked `failed`, no `processed_at` set — the next run retries the whole set |
| Poll exceeds `BATCH_POLL_TIMEOUT` | run marked `failed`, `batch_id` kept so the batch can be recovered by hand within 29 days |
| One item comes back as invalid JSON | logged with the raw response, counted in `posts_failed`, post left pending — the rest of the batch is unaffected |
| A submitted post gets no result line | counted in `posts_failed` and left pending, so it cannot be silently lost |
| Geocoding finds nothing, or fails | venue created with NULL coordinates; the event lands normally |
| Venue resolution fails outright | logged; the event row survives and the post still counts as processed |

## Observability

Every log line inside an ingestion run carries `run_id`:

```
INFO  ingestion run started    run_id=42 sources=87
WARN  source failed            run_id=42 username=xxx kind=transient attempt=2
ERROR source deactivated       run_id=42 username=yyy reason="not a business account"
INFO  ingestion run finished   run_id=42 status=partial ok=85 failed=2 new=31 updated=104
```

## Token management

The long-lived IG token lasts 60 days and can be renewed **before** it expires. Let it lapse and the whole OAuth flow has to be redone.

Auto-refresh is a later phase. For now:

- **Startup check** — `GET /me?fields=id` runs at boot. It never stops the service: with a missing, expired or rejected token only ingestion is out of action, while the admin API, filter and processing stay up.
- **Token state**: `GET /api/v1/admin/pipeline/status` reports it as `instagram_token`, and the admin page shows it. Every Instagram call updates it. While it is not `ok` the token is checked again every 15 minutes, and right away when an admin saves a new one. `/me` cannot see missing permissions, so a `permission` problem only clears once a real fetch works: run ingestion after fixing it.
- **Fatal alert** — error code `190` sends a Google Chat notification saying a new OAuth flow is required.

## Post images

The image links Instagram returns are **signed CDN URLs that expire after about four and a half days**, and a post only gets a fresh one while it is among the latest `IG_MEDIA_LIMIT` posts of its account. For a reel, `media_url` is an `.mp4` (or missing); the picture is `thumbnail_url`.

So the last step of every processing run (`internal/services/postimage`) copies images of event posts to the public `post-images` bucket in Supabase Storage and writes the permanent link to `ig_raw_posts.image_url`, which core-api serves first. It needs `SUPABASE_URL` and `SUPABASE_SECRET_KEY`; without them it does nothing. The bucket is created on first use.

- Images are stored as JPEG, at most 800 px wide, under `posts/w800/`: the free Supabase plan allows 1 GB of files and 5 GB of traffic a month. Full-size copies from before that are replaced, and then deleted, by the same step.
- Up to 300 images per run, unfinished events first, so the first backfill spreads over a few runs.
- If the stored link already expired and the event is not over, the account's older posts are paged through on Instagram for a fresh link. Posts found on the way are not saved, so this never queues LLM work.
- A post whose image could not be fetched (deleted, for example) gets `image_checked_at` and is tried again after 12 hours.

## Rate limits

Business Discovery falls under Platform Rate Limiting (not the tighter Business Use Case limit). One source costs one API call: 100 sources every 6 hours is ~400 calls/day, far below the ceiling.

Past roughly 150 sources — or a schedule tighter than 6 hours — switch to a tiered schedule instead: frequent posters every 6 hours, everything else once a day, driven by a new `sync_interval_hours` column on `ig_sources`.

## Batches and why processing uses one

The Batch API costs half of what the same requests cost synchronously, and this is a cron job with nobody waiting on the answer — the tradeoff is free. The system prompt is byte-identical across every request in a batch and carries a cache breakpoint, so it is billed once per batch rather than once per post.

A processing run:

```
1. SELECT pending posts (LIMIT LLM_POST_LIMIT)
2. 0 rows      → close the run as completed, submit nothing
3. Submit one batch, record batch_id on processing_runs immediately
4. Poll every BATCH_POLL_INTERVAL until the batch ends, or BATCH_POLL_TIMEOUT
5. Fetch results and write them straight away, in the same run
6. Per post: upsert the event → resolve the venue → stamp processed_at
7. Close out processing_runs with the counters
```

Two ordering rules carry most of the correctness:

- **Results are written the moment they are fetched.** Batch results expire after 29 days, and a `batch_id` parked in a table with nobody fetching it is a slow data leak. There is deliberately no "fetch a previous run's results later" path.
- **`processed_at` is stamped last.** A failure anywhere above it leaves the post pending, so the next run retries it. A post can be processed twice; it can never be silently dropped.

## Venue matching

A name from a post is resolved in this order, and only the last step creates a row:

1. **Name**: exact match on `venues.name_normalized`.
2. **Another name**: exact match on `venue_aliases.name_normalized`. Aliases come from earlier location matches, and from renames and merges in the admin.
3. **Location**: the name is geocoded, and if the point lies within a venue's radius it is that venue, the nearest one when several cover it. The radius is `venues.radius_m`, set per venue in the admin, or `VENUE_DEFAULT_RADIUS_M`. The name is then saved as an alias, so it is never geocoded again.
4. **New venue**: nothing covers the point, or there is no point.

When the match is a place inside the venue (further away than the default radius and really named differently, such as a cinema in a mall), its name is kept in `venue_aliases.detail_text` and fills `events.address_detail` where the post gives no detail of its own.

`normalizeVenueName` lowercases, collapses whitespace and trims trailing punctuation: enough to unify `BACC`, `bacc` and `BACC  `, and deliberately not enough to unify `BACC` with `หอศิลป์กรุงเทพ`. Names that cannot be geocoded therefore still become separate rows; merge them in the admin. Changing this function needs the same change in Core-Service (`src/libs/venue-merge.ts`).

Merging rows that already exist is Core-Service's job (`npm run venues:merge` there).

## Geocoding

Nominatim was chosen because it is free and its results may be cached indefinitely, which Google's terms forbid. The price is a strict usage policy, and both halves of it are enforced in the client rather than trusted to callers:

- **One request per second** (`GEOCODE_MIN_INTERVAL`). Config validation refuses to boot with anything lower while pointed at the public instance.
- **An identifiable `User-Agent`** (`GEOCODE_USER_AGENT`). Nominatim blocks clients without one; an empty value is a boot failure.

Breaking either gets the IP blocked, which takes the whole service down — so neither is a warning.

A venue that cannot be geocoded is still created, with `lat`/`lng`/`geocoded_at` left NULL. The event exists and is fully usable; it just has no pin on the map until someone fixes the address.

## Review status

`events.review_status` starts as:

| Extraction | `review_status` |
|---|---|
| `is_event = true` and `confidence = high` | `auto_published` |
| anything else | `pending` |

Reprocessing never overwrites `review_status`, so a re-run cannot undo an approve or reject an admin already made by hand.

Note one deliberate deviation from the spec's SQL: the spec keys `auto_published` on confidence alone, which would auto-publish a post the model was *confidently sure is not an event*. Since `review_status` is what the read side filters on, the condition here also requires `is_event`.

## Reprocessing an edited caption

Captions get edited after posting — a corrected date, an added signup link. Ingestion stores a `caption_hash` alongside each post and clears both `processed_at` and `is_event` when it changes, which sends the post back through filter and then processing: an edited caption invalidates the gate's verdict as much as the extraction. `UNIQUE (raw_post_id)` on `events` makes that an UPDATE of the existing row rather than a duplicate.

Fields an admin has corrected (`events.edited_fields`, written by Core-Service) keep the admin's value: the rest of the row is refreshed around them.

Whether an edited caption *should* also reset an admin's approve/reject decision is an open question, deliberately left for a later phase.

**On first deploy:** every existing `ig_raw_posts` row has `caption_hash = NULL`, so the next ingestion run writes a hash and clears `processed_at`. Since nothing has been processed yet in Phase 1, this is a no-op in practice — but it is worth knowing if you deploy this against a database that already has processed rows.

## Bruno collection

`bruno/Naidee Ingestion Service` covers the whole surface. Open it, pick the **Local** environment, and set `Admin_Api_Key` — it is the only thing you have to fill in.

| Folder | Request | What it is for |
|---|---|---|
| System | Health | database reachability |
| Admin | Trigger Ingestion | triggers an ingestion run (`?wait=true`) |
| Admin | Trigger Filter | starts a filter run; captures `run_id` into `Filter_Run_Id` |
| Admin | Get Filter Status | polls the run Trigger Filter just captured |
| Admin | Trigger Processing | starts a processing run; captures `run_id` into the environment. Has a disabled `limit` query param to try |
| Admin | Trigger Transit Refresh | pulls the station list again; captures `run_id` into `Transit_Run_Id` |
| Admin | Get Transit Refresh Status | polls the run Trigger Transit Refresh just captured |
| Admin | Trigger Walking Recalculation | recomputes walking times; captures `run_id` into `Walking_Run_Id` |
| Admin | Get Walking Recalculation Status | polls the run Trigger Walking Recalculation just captured |
| Admin | Trigger Food | starts the food job; captures `run_id` into `Food_Run_Id` |
| Admin | Get Food Status | polls the run Trigger Food just captured |
| Admin | Get Processing Status | polls the run Trigger Processing just captured |

Trigger Processing writes `run_id` into `Run_Id` after every response, so **Trigger Processing → Get Processing Status** works back to back with nothing to copy by hand. Trigger Filter does the same into `Filter_Run_Id`, kept separate so a filter run id is never polled against the processing endpoint. It captures the id from a `409` too, which is the case you most want to look at: that response names the run already in the way.

Requests point at `http://localhost:8082`, hardcoded per-request rather than a `Base_URL` variable, matching this collection's existing convention.

## Development

```bash
cp .env.example .env
go build ./...
go test ./...
go test -race ./...
go run ./cmd/ingestion-service
```

The service validates its whole configuration at boot — the ingestion, filter and processing variables alike — and refuses to start on a problem, rather than dying at the first cron tick. Set `RUN_ON_STARTUP=true` / `FILTER_RUN_ON_STARTUP=true` / `PROCESSING_RUN_ON_STARTUP=true` to trigger a run immediately instead of waiting for its schedule.

## Testing

```bash
go test -race ./...
```

The orchestrators, the batch-response decoding, and the admin routes are all covered without a database or an API key. The batch client is an interface precisely so the tests never spend money.
