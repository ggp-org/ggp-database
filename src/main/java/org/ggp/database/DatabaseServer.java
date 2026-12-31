package org.ggp.database;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.cloud.datastore.Datastore;
import com.google.cloud.datastore.Entity;
import com.google.cloud.datastore.Key;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import io.javalin.Javalin;
import io.javalin.http.Context;
import java.io.BufferedWriter;
import java.io.OutputStreamWriter;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.ggp.cloud.datastore.DatastoreClients;
import org.ggp.cloud.http.SsrfSafeHttpClient;
import org.ggp.cloud.security.OidcTokenVerifier;
import org.ggp.cloud.security.RateLimiter;
import org.ggp.cloud.sse.SseBroadcaster;
import org.ggp.cloud.web.SecurityHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Modern Java 21 Cloud Run service for {@code database.ggp.org}:
 * - Parameterized Cloud Datastore queries (zero JDOQL injection)
 * - Compressed stats/logs with GCS overflow ({@code ggp-database-storedjson})
 * - SSE live updates with 50s graceful reconnect (under Firebase Hosting's 60s timeout)
 * - OIDC-authenticated Pub/Sub push & internal task endpoints (no unauthenticated admin aliases)
 * - Web-based host reports replacing retired GAE Mail API
 */
public final class DatabaseServer {
    private static final Logger LOG = LoggerFactory.getLogger(DatabaseServer.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final DatabaseConfig config;
    private final Datastore datastore;
    private final MatchQueryService queryService;
    private final StoredJsonService storedJsonService;
    private final ReportService reportService;
    private final SseBroadcaster sseBroadcaster;
    private final RateLimiter rateLimiter;
    private final SsrfSafeHttpClient httpClient;
    private final OidcTokenVerifier oidcVerifier;
    private final Javalin app;

    public DatabaseServer(DatabaseConfig config, Datastore datastore, Storage storage) {
        this.config = config;
        this.datastore = datastore;
        this.queryService = new MatchQueryService(datastore);
        this.storedJsonService = new StoredJsonService(datastore, storage, config.storedJsonBucket());
        this.reportService = new ReportService(datastore);
        this.sseBroadcaster = new SseBroadcaster();
        this.rateLimiter = new RateLimiter(120, Duration.ofMinutes(1));
        this.httpClient = new SsrfSafeHttpClient();
        this.oidcVerifier = config.oidcAudience().isBlank()
            ? null
            : new OidcTokenVerifier(config.oidcAudience(), config.oidcAllowedEmails());
        this.app = createApp();
    }

    private Javalin createApp() {
        Javalin javalin = Javalin.create(cfg -> {
            cfg.showJavalinBanner = false;
            cfg.http.maxRequestSize = 2 * 1024 * 1024L;
        });

        javalin.options("/*", ctx -> {
            applyHeaders(ctx, SecurityHeaders.publicCorsHeaders());
            ctx.status(204);
        });

        javalin.get("/health", ctx -> {
            applyHeaders(ctx, SecurityHeaders.apiDefaults());
            ctx.header("X-Robots-Tag", "noindex, nofollow");
            ctx.contentType("application/json; charset=utf-8");
            ctx.result("{\"status\":\"ok\",\"service\":\"ggp-database\"}");
        });

        javalin.get("/robots.txt", ctx -> {
            applyHeaders(ctx, SecurityHeaders.apiDefaults());
            ctx.header("X-Robots-Tag", "noindex, nofollow");
            ctx.contentType("text/plain; charset=utf-8");
            ctx.result("User-agent: *\nDisallow: /\n");
        });

        // Public read-only query, stats, logs, and web report endpoints
        javalin.get("/query/*", ctx -> {
            if (!beginPublicApi(ctx)) return;
            String rpc = ctx.path().substring("/query/".length());
            Optional<ObjectNode> result = queryService.execute(rpc);
            if (result.isEmpty()) {
                ctx.status(404).result("{\"error\":\"Query not found\"}");
                return;
            }
            if (rpc.startsWith("filter,recent,") || rpc.startsWith("filterActive")) {
                ctx.header("Cache-Control", "public, max-age=5, s-maxage=5, stale-while-revalidate=15");
            } else {
                ctx.header("Cache-Control", "public, max-age=15, s-maxage=15, stale-while-revalidate=60");
            }
            ctx.result(result.get().toString());
        });

        javalin.get("/api/search/matches", ctx -> {
            if (!beginPublicApi(ctx)) return;
            String q = ctx.queryParam("q");
            if (q == null) q = "";
            int limit = 12;
            String rawLimit = ctx.queryParam("limit");
            if (rawLimit != null && !rawLimit.isBlank()) {
                try {
                    limit = Integer.parseInt(rawLimit.trim());
                } catch (NumberFormatException ignored) {
                    limit = 12;
                }
            }
            ctx.header("Cache-Control", "public, max-age=15, s-maxage=15, stale-while-revalidate=60");
            ctx.result(queryService.searchMatches(q, limit).toString());
        });

        javalin.get("/statistics/*", ctx -> {
            if (!beginPublicApi(ctx)) return;
            String statsPath = ctx.path().substring("/statistics/".length());
            Optional<String> json = storedJsonService.getStatsJson(statsPath);
            if (json.isEmpty()) {
                ctx.status(404).result("{\"error\":\"Statistics not found\"}");
                return;
            }
            ctx.header("Cache-Control", "public, max-age=120, s-maxage=120, stale-while-revalidate=300");
            ctx.result(json.get());
        });

        javalin.get("/logs/*", ctx -> {
            if (!beginPublicApi(ctx)) return;
            String logPath = ctx.path().substring("/logs/".length());
            Optional<String> json = storedJsonService.getMatchLogJson(logPath);
            if (json.isEmpty()) {
                ctx.status(404).result("{\"error\":\"Match log not found\"}");
                return;
            }
            ctx.header("Cache-Control", "public, max-age=3600, s-maxage=3600, stale-while-revalidate=86400");
            ctx.result(json.get());
        });

        javalin.get("/reports/host/{host}", ctx -> {
            if (!beginPublicApi(ctx)) return;
            ObjectNode report = reportService.buildHostReport(ctx.pathParam("host"));
            ctx.header("Cache-Control", "public, max-age=60, s-maxage=60, stale-while-revalidate=120");
            ctx.result(report.toString());
        });

        // SSE live updates (replaces retired GAE Channel API; 50s graceful close under Firebase's 60s timeout)
        javalin.get("/events/match/{matchId}", ctx -> {
            String matchId = ctx.pathParam("matchId");
            if (!isValidMatchTopicId(matchId)) {
                applyHeaders(ctx, SecurityHeaders.apiDefaults());
                ctx.status(400).contentType("application/json; charset=utf-8")
                    .result("{\"error\":\"Invalid match event topic\"}");
                return;
            }
            streamSse(ctx, "match:" + matchId);
        });
        javalin.get("/events/query/*", ctx -> {
            String queryTail = ctx.path().substring("/events/query/".length());
            if (!isValidQueryTopic(queryTail)) {
                applyHeaders(ctx, SecurityHeaders.apiDefaults());
                ctx.status(400).contentType("application/json; charset=utf-8")
                    .result("{\"error\":\"Invalid query event topic\"}");
                return;
            }
            streamSse(ctx, "query:" + queryTail);
        });

        // OIDC-authenticated Cloud Pub/Sub push endpoint (replaces unauthenticated /ingest_match & HTTP PuSH)
        javalin.post("/internal/pubsub/matches", this::handlePubSubPush);

        javalin.exception(Exception.class, (e, ctx) -> {
            LOG.error("Unhandled error on {}", ctx.path(), e);
            applyHeaders(ctx, SecurityHeaders.apiDefaults());
            ctx.status(500).contentType("application/json; charset=utf-8")
                .result("{\"error\":\"Internal server error\"}");
        });

        return javalin;
    }

    static boolean isValidMatchTopicId(String id) {
        return id != null && !id.isEmpty() && id.length() <= 128
            && id.matches("[A-Za-z0-9._-]+");
    }

    static boolean isValidQueryTopic(String query) {
        if (query == null || query.isEmpty() || query.length() > 256) {
            return false;
        }
        return query.startsWith("filter,")
            || query.startsWith("filterPlayer,")
            || query.startsWith("filterGame,")
            || query.startsWith("filterTournament,")
            || query.startsWith("filterActive,")
            || query.startsWith("filterActiveSet,");
    }

    private void streamSse(Context ctx, String topic) {
        applyHeaders(ctx, SecurityHeaders.publicCorsHeaders());
        ctx.header("X-Robots-Tag", "noindex, nofollow");
        if (!checkRateLimit(ctx)) return;

        Long lastEventId = null;
        String rawLast = ctx.header("Last-Event-ID");
        if (rawLast != null && !rawLast.isBlank()) {
            try {
                lastEventId = Long.parseLong(rawLast.trim());
            } catch (NumberFormatException ignored) {
                lastEventId = null;
            }
        }

        ctx.res().setStatus(200);
        ctx.res().setContentType("text/event-stream; charset=utf-8");
        ctx.res().setHeader("Cache-Control", "no-cache, no-transform");
        ctx.res().setHeader("X-Accel-Buffering", "no");
        try (BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(ctx.res().getOutputStream(), StandardCharsets.UTF_8))) {
            sseBroadcaster.stream(
                topic,
                lastEventId,
                writer,
                SseBroadcaster.DEFAULT_MAX_CONNECTION_DURATION,
                SseBroadcaster.DEFAULT_HEARTBEAT_INTERVAL
            );
        } catch (Exception e) {
            LOG.debug("SSE stream closed for {}: {}", topic, e.getMessage());
        }
    }

    private void handlePubSubPush(Context ctx) {
        if (!requireOidc(ctx)) return;
        try {
            JsonNode envelope;
            JsonNode event;
            try {
                envelope = MAPPER.readTree(ctx.body());
                JsonNode messageNode = envelope.path("message");
                String encodedData = messageNode.path("data").asText("");
                if (encodedData.isEmpty()) {
                    LOG.warn("Ignoring Pub/Sub message with empty data");
                    ctx.status(204);
                    return;
                }
                String decoded = new String(Base64.getDecoder().decode(encodedData), StandardCharsets.UTF_8);
                event = MAPPER.readTree(decoded);
            } catch (IllegalArgumentException | com.fasterxml.jackson.core.JsonProcessingException e) {
                // Permanent poison message: ack so Pub/Sub does not retry forever.
                LOG.warn("Ignoring malformed Pub/Sub envelope/payload: {}", e.getMessage());
                ctx.status(204);
                return;
            }

            String matchUrl = event.path("matchURL").asText("");
            if (matchUrl.isBlank() || !isAllowedMatchUrl(matchUrl)) {
                LOG.warn("Rejected disallowed matchURL from Pub/Sub: {}", matchUrl);
                ctx.status(204);
                return;
            }

            String matchKey = extractMatchKeyFromUrl(matchUrl);
            if (matchKey.isEmpty()) {
                LOG.warn("Rejected matchURL without match key from Pub/Sub: {}", matchUrl);
                ctx.status(204);
                return;
            }
            String canonicalFetchUrl = "https://matches.ggp.org/matches/" + matchKey + "/";

            // Fetch authoritative match JSON over SSRF-safe HTTP client (always HTTPS canonical host)
            SsrfSafeHttpClient.HttpResult fetchResult = httpClient.get(URI.create(canonicalFetchUrl));
            if (fetchResult.statusCode() == 404) {
                LOG.warn("Ignoring Pub/Sub notification for missing match {}", canonicalFetchUrl);
                ctx.status(204);
                return;
            }
            if (fetchResult.statusCode() != 200) {
                ctx.status(503).result("{\"error\":\"Match fetch failed\"}");
                return;
            }

            if (datastore != null) {
                String entityUrl = resolveCanonicalEntityUrl(matchKey, canonicalFetchUrl);
                Key key = datastore.newKeyFactory().setKind(CondensedMatchCodec.KIND).newKey(entityUrl);
                Entity condensed;
                try {
                    condensed = CondensedMatchCodec.fromFullMatchJson(key, entityUrl, fetchResult.bodyUtf8());
                } catch (external.JSON.JSONException | IllegalArgumentException e) {
                    LOG.warn("Ignoring unparseable match payload {}: {}", canonicalFetchUrl, e.getMessage());
                    ctx.status(204);
                    return;
                }
                datastore.put(condensed);

                String matchId = DatastoreClients.getStringOrDefault(condensed, "matchId", "");
                String hostHash = DatastoreClients.getStringOrDefault(condensed, "hashedMatchHostPK", "");
                String gameMetaUrl = DatastoreClients.getStringOrDefault(condensed, "gameMetaURL", "");
                String eventJson = CondensedMatchCodec.toJson(condensed).toString();

                sseBroadcaster.publish("match:" + matchKey, "update", eventJson);
                if (!matchId.isEmpty() && !matchId.equals(matchKey)) {
                    sseBroadcaster.publish("match:" + matchId, "update", eventJson);
                }
                sseBroadcaster.publish("query:filter,recent,all", "update", eventJson);
                if (hostHash.isEmpty()) {
                    sseBroadcaster.publish("query:filter,recent,unsigned", "update", eventJson);
                } else {
                    sseBroadcaster.publish("query:filter,recent," + hostHash, "update", eventJson);
                    if (!gameMetaUrl.isEmpty()) {
                        sseBroadcaster.publish("query:filterGame,recent," + hostHash + "," + gameMetaUrl, "update", eventJson);
                    }
                    List<String> players = DatastoreClients.getStringList(condensed, "playerNamesFromHost");
                    for (String p : players) {
                        if (!p.isBlank()) {
                            sseBroadcaster.publish("query:filterPlayer,recent," + hostHash + "," + p, "update", eventJson);
                        }
                    }
                }
            }
            ctx.status(204);
        } catch (CondensedMatchCodec.InvalidSignatureException e) {
            LOG.warn("Ignoring match with invalid signature: {}", e.getMessage());
            ctx.status(204);
        } catch (Exception e) {
            LOG.error("Pub/Sub ingestion error", e);
            ctx.status(500).result("{\"error\":\"Ingestion failed\"}");
        }
    }

    private String resolveCanonicalEntityUrl(String matchKey, String canonicalHttpsUrl) {
        String legacyHttpUrl = "http://matches.ggp.org/matches/" + matchKey + "/";
        Key legacyKey = datastore.newKeyFactory().setKind(CondensedMatchCodec.KIND).newKey(legacyHttpUrl);
        if (datastore.get(legacyKey) != null) {
            return legacyHttpUrl;
        }
        return canonicalHttpsUrl;
    }

    private boolean isAllowedMatchUrl(String rawUrl) {
        try {
            URI uri = URI.create(rawUrl);
            String host = uri.getHost();
            return host != null
                && (host.equalsIgnoreCase("matches.ggp.org") || host.equalsIgnoreCase("matchbox.ggp.org"))
                && uri.getPath() != null
                && uri.getPath().startsWith("/matches/");
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    static String extractMatchKeyFromUrl(String rawUrl) {
        if (rawUrl == null || rawUrl.isBlank()) {
            return "";
        }
        try {
            String path = URI.create(rawUrl.trim()).getPath();
            if (path == null) {
                return "";
            }
            String prefix = "/matches/";
            int idx = path.indexOf(prefix);
            if (idx < 0) {
                return "";
            }
            String rest = path.substring(idx + prefix.length());
            int slash = rest.indexOf('/');
            String key = slash >= 0 ? rest.substring(0, slash) : rest;
            return key.trim();
        } catch (IllegalArgumentException e) {
            return "";
        }
    }

    private boolean requireOidc(Context ctx) {
        if (oidcVerifier == null) {
            ctx.status(403).contentType("application/json; charset=utf-8")
                .result("{\"error\":\"OIDC verification not configured\"}");
            return false;
        }
        if (oidcVerifier.verifyAuthorizationHeader(ctx.header("Authorization")).isEmpty()) {
            ctx.status(401).contentType("application/json; charset=utf-8")
                .result("{\"error\":\"Unauthorized\"}");
            return false;
        }
        return true;
    }

    private boolean beginPublicApi(Context ctx) {
        applyHeaders(ctx, SecurityHeaders.publicCorsHeaders());
        applyHeaders(ctx, SecurityHeaders.apiDefaults());
        ctx.header("X-Robots-Tag", "noindex, nofollow");
        ctx.contentType("application/json; charset=utf-8");
        return checkRateLimit(ctx);
    }

    private boolean checkRateLimit(Context ctx) {
        String clientIp = RateLimiter.extractClientIp(ctx.header("X-Forwarded-For"), ctx.ip(), 1);
        RateLimiter.Decision decision = rateLimiter.check(clientIp);
        if (!decision.allowed()) {
            ctx.header("Retry-After", String.valueOf(decision.retryAfterSeconds()));
            ctx.status(429).contentType("application/json; charset=utf-8")
                .result("{\"error\":\"Rate limit exceeded\"}");
            return false;
        }
        return true;
    }

    private static void applyHeaders(Context ctx, Map<String, String> headers) {
        headers.forEach(ctx::header);
    }

    public Javalin start(int port) {
        return app.start(port);
    }

    public void stop() {
        app.stop();
    }

    public static void main(String[] args) {
        DatabaseConfig config = DatabaseConfig.fromEnv();
        Datastore datastore = null;
        Storage storage = null;
        try {
            datastore = DatastoreClients.createDefault();
            storage = StorageOptions.getDefaultInstance().getService();
        } catch (Exception e) {
            LOG.warn("Starting without full GCP client bindings: {}", e.getMessage());
        }
        DatabaseServer server = new DatabaseServer(config, datastore, storage);
        LOG.info("Starting ggp-database on port {} (project={}, bucket={})",
            config.port(), config.projectId(), config.storedJsonBucket());
        server.start(config.port());
    }
}
