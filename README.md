# ggp-database

Match archive, query, statistics, and 7-day host activity report API powering `database.ggp.org`.

## Architecture

- **Runtime:** Java 21 + Javalin 6.7.0 (`org.ggp.database.DatabaseServer`)
- **Hosting:** Containerized on `eclipse-temurin:21-jre-noble` (Ubuntu 24.04 LTS), served behind a Firebase Hosting rewrite (`firebase.json`)
- **Storage:** Firestore in Datastore mode (`index.yaml` tracks the 15 composite indexes on `CondensedMatch`) with Cloud Storage overflow for large compressed JSON payloads
- **Shared library:** `org.ggp:ggp-cloud-common:2.1.0` (from `ggp-org/ggp-appengine`)

## Key Endpoints

- `GET /health` — Service health check
- `GET /query/...` — Match queries by host, game, player, tournament, and recency (`export1000`/`recent1000` cached 60s)
- `GET /api/search/matches` — Prefix/exact match search (cached 30s)
- `GET /statistics/...` — Overall, per-game, and per-player statistics (including Elo & Agon metrics)
- `GET /reports/host/{host}` — 7-day activity report (`all`, `unsigned`, `tiltyard`, etc.)

## Configuration & Operations

- `GGP_RATE_LIMIT_PER_MIN` (default `120`) — General per-IP rate limit per minute.
- `GGP_BULK_RATE_LIMIT_PER_MIN` (default `20`) — Stricter per-IP rate limit for bulk endpoints (`export1000`, `recent1000`, `/api/search/matches`, `/reports/host/*`).
- `GGP_TRUSTED_PROXY_HOPS` (default `1`) — Number of trusted reverse-proxy hops stripped from `X-Forwarded-For` when extracting client IP (set to match the hosting/load-balancer topology so clients cannot spoof rate-limit keys).
- **Pub/Sub dead-letter topic:** Configure the Cloud Pub/Sub push subscription for `POST /internal/pubsub/matches` with a dead-letter topic (e.g., `matches-dlq`, `maxDeliveryAttempts: 5`) so transient HTTP `5xx` failures are isolated after retries while permanent poison messages continue returning HTTP `204`.

## Local Development & Deployment

With sibling repositories (`ggp-appengine`, `ggp-base`) available:

```bash
# Run tests
../ggp-appengine/tools/ggp test database

# Build staged runtime JARs
../ggp-appengine/tools/ggp build database

# Deploy
../ggp-appengine/tools/ggp deploy database
```

Standalone Gradle test run:

```bash
gradle -p ../ggp-appengine/tools/ggp-base-publisher -PggpBaseSrcDir=../../ggp-base publishToMavenLocal
gradle -p ../ggp-appengine publishToMavenLocal
gradle test
```

Legacy pre-modernization code is preserved at tag `legacy-gae-java7`.
