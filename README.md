# ggp-database

Match archive, query, statistics, and 7-day host activity report API powering `database.ggp.org`.

## Architecture

- **Runtime:** Java 21 + Javalin 6.3.0 (`org.ggp.database.DatabaseServer`)
- **Hosting:** Containerized on `eclipse-temurin:21-jre-noble` (Ubuntu 24.04 LTS), served behind a Firebase Hosting rewrite (`firebase.json`)
- **Storage:** Firestore in Datastore mode (`index.yaml` tracks the 14 composite indexes on `CondensedMatch`) with Cloud Storage overflow for large compressed JSON payloads
- **Shared library:** `org.ggp:ggp-cloud-common:2.0.0` (from `ggp-org/ggp-appengine`)

## Key Endpoints

- `GET /health` — Service health check
- `GET /query/...` — Match queries by host, game, player, tournament, and recency
- `GET /statistics/...` — Overall, per-game, and per-player statistics (including Elo & Agon metrics)
- `GET /reports/host/{host}` — 7-day activity report (`all`, `unsigned`, `tiltyard`, etc.)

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
