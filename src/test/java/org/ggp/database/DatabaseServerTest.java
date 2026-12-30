package org.ggp.database;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.javalin.Javalin;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class DatabaseServerTest {
    private static DatabaseServer server;
    private static String baseUrl;
    private static HttpClient client;

    @BeforeAll
    static void startServer() {
        DatabaseConfig cfg = new DatabaseConfig(
            0, "test-project", "test-bucket", "", List.of(),
            "https://tiltyard.ggp.org", "https://matches.ggp.org"
        );
        server = new DatabaseServer(cfg, null, null);
        Javalin app = server.start(0);
        baseUrl = "http://127.0.0.1:" + app.port();
        client = HttpClient.newHttpClient();
    }

    @AfterAll
    static void stopServer() {
        if (server != null) server.stop();
    }

    @Test
    void servesHealthAndRemovesUnauthenticatedLegacyAliases() throws Exception {
        HttpResponse<String> health = client.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/health")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, health.statusCode());

        for (String removed : List.of("/push_subscribe", "/update_stats", "/update_ongoing", "/ingest_match")) {
            HttpResponse<String> resp = client.send(
                HttpRequest.newBuilder(URI.create(baseUrl + removed)).GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(404, resp.statusCode(), "Legacy alias should be removed: " + removed);
        }
    }

    @Test
    void rejectsUnauthenticatedPubSubPush() throws Exception {
        HttpResponse<String> resp = client.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/internal/pubsub/matches"))
                .POST(HttpRequest.BodyPublishers.ofString("{}"))
                .build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(403, resp.statusCode());
    }

    @Test
    void servesEmptyQueryAndReportSafely() throws Exception {
        HttpResponse<String> query = client.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/query/filter,recent,all")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, query.statusCode());
        assertTrue(query.body().contains("queryMatches"));
        assertEquals("86400", query.headers().firstValue("Access-Control-Max-Age").orElse(""));

        for (String verb : List.of("filterActive", "filterActiveSet")) {
            HttpResponse<String> activeQuery = client.send(
                HttpRequest.newBuilder(URI.create(baseUrl + "/query/" + verb + ",recent,all")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(200, activeQuery.statusCode(), "Expected 200 for " + verb);
            assertTrue(activeQuery.body().contains("queryMatches"));
        }

        HttpResponse<String> report = client.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/reports/host/tiltyard")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, report.statusCode());
        assertTrue(report.body().contains("90bd08a7df7b8113a45f1e537c1853c3974006b2"));
        String reportCache = report.headers().firstValue("Cache-Control").orElse("");
        assertTrue(reportCache.contains("max-age=60"), "Expected max-age=60 in Cache-Control: " + reportCache);
        assertTrue(reportCache.contains("stale-while-revalidate=120"), "Expected stale-while-revalidate=120 in Cache-Control: " + reportCache);
        assertEquals("noindex, nofollow", report.headers().firstValue("X-Robots-Tag").orElse(""));

        HttpResponse<String> robots = client.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/robots.txt")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, robots.statusCode());
        assertTrue(robots.body().contains("Disallow: /"));
        assertEquals("noindex, nofollow", robots.headers().firstValue("X-Robots-Tag").orElse(""));

        HttpResponse<String> allReport = client.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/reports/host/all")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, allReport.statusCode());
        assertTrue(allReport.body().contains("\"host\":\"all\""));

        HttpResponse<String> unsignedReport = client.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/reports/host/unsigned")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, unsignedReport.statusCode());
        assertTrue(unsignedReport.body().contains("\"host\":\"unsigned\""));
    }

    @Test
    void searchesMatchesSafelyAndEnforcesMinQueryLength() throws Exception {
        HttpResponse<String> resp = client.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/api/search/matches?q=ticTacToe")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, resp.statusCode());
        assertEquals("*", resp.headers().firstValue("Access-Control-Allow-Origin").orElse(""));
        assertTrue(resp.body().contains("\"query\":\"ticTacToe\""));
        assertTrue(resp.body().contains("\"matches\":[]"));

        HttpResponse<String> tooShort = client.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/api/search/matches?q=a")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, tooShort.statusCode());
        assertTrue(tooShort.body().contains("\"matches\":[]"));
    }

    @Test
    void candidateGameUrlsIncludeHttpsAndHttp() {
        List<String> urls = MatchQueryService.buildCandidateGameUrls("ticTacToe");
        assertTrue(urls.contains("https://games.ggp.org/base/games/ticTacToe/v0/"));
        assertTrue(urls.contains("https://games.ggp.org/base/games/ticTacToe/v1/"));
        assertTrue(urls.contains("http://games.ggp.org/base/games/ticTacToe/v0/"));
        assertTrue(urls.contains("http://games.ggp.org/base/games/ticTacToe/v1/"));
        assertTrue(urls.contains("https://games.ggp.org/dresden/games/ticTacToe/v0/"));
        assertTrue(urls.contains("http://games.ggp.org/dresden/games/ticTacToe/v0/"));
    }

    @Test
    void extractsMatchKeyFromSpectatorUrls() {
        assertEquals(
            "f7fd014a92b7612167f0bc74eea7c7c1ad3a08fb",
            DatabaseServer.extractMatchKeyFromUrl("https://matches.ggp.org/matches/f7fd014a92b7612167f0bc74eea7c7c1ad3a08fb/")
        );
        assertEquals(
            "abc123",
            DatabaseServer.extractMatchKeyFromUrl("http://matches.ggp.org/matches/abc123")
        );
        assertEquals(
            "legacybox456",
            DatabaseServer.extractMatchKeyFromUrl("http://matchbox.ggp.org/matches/legacybox456/")
        );
        assertEquals("", DatabaseServer.extractMatchKeyFromUrl("https://matches.ggp.org/health"));
        assertEquals("", DatabaseServer.extractMatchKeyFromUrl(""));
    }

    @Test
    void setsShortCacheControlOnRecentAndActiveQueriesAndDefaultsIsAbortedFalse() throws Exception {
        HttpResponse<String> recent = client.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/query/filter,recent,all")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, recent.statusCode());
        assertEquals(
            "public, max-age=5, s-maxage=5, stale-while-revalidate=15",
            recent.headers().firstValue("Cache-Control").orElse("")
        );

        HttpResponse<String> active = client.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/query/filterActive,recent,all")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, active.statusCode());
        assertEquals(
            "public, max-age=5, s-maxage=5, stale-while-revalidate=15",
            active.headers().firstValue("Cache-Control").orElse("")
        );

        var key = com.google.cloud.datastore.Key.newBuilder(
            "test-project",
            CondensedMatchCodec.KIND,
            "https://matches.ggp.org/matches/test123/"
        ).build();
        String json = """
            {
              "matchId": "tiltyard.ticTacToe.1",
              "startTime": 1700000000000,
              "startClock": 30,
              "playClock": 15,
              "gameMetaURL": "https://games.ggp.org/base/games/ticTacToe/v0/",
              "playerNamesFromHost": ["p1", "p2"],
              "isCompleted": false
            }
            """;
        var entity = CondensedMatchCodec.fromFullMatchJson(key, "https://matches.ggp.org/matches/test123/", json);
        assertTrue(entity.contains("isAborted"));
        assertEquals(false, entity.getBoolean("isAborted"));
    }

    @Test
    void verifiesLegacyA0AndModernA1SignedMatchesAndRejectsTamperedA1() throws Exception {
        var kp = org.ggp.base.util.crypto.BaseCryptography.generateKeys();
        var key = com.google.cloud.datastore.Key.newBuilder(
            "test-project",
            CondensedMatchCodec.KIND,
            "https://matches.ggp.org/matches/signed123/"
        ).build();

        var a0 = new external.JSON.JSONObject()
            .put("matchId", "tiltyard.ticTacToe.a0")
            .put("startTime", 1700000000000L)
            .put("startClock", 30)
            .put("playClock", 15)
            .put("gameMetaURL", "https://games.ggp.org/base/games/ticTacToe/v0/")
            .put("playerNamesFromHost", new external.JSON.JSONArray().put("p1").put("p2"))
            .put("isCompleted", true);
        org.ggp.base.util.crypto.SignableJSON.signJSON(a0, kp.thePublicKey, kp.thePrivateKey);
        var a0Entity = CondensedMatchCodec.fromFullMatchJson(key, "https://matches.ggp.org/matches/signed123/", a0.toString());
        assertEquals("tiltyard.ticTacToe.a0", a0Entity.getString("matchId"));

        var a1 = new external.JSON.JSONObject()
            .put("matchId", "tiltyard.ticTacToe.a1")
            .put("startTime", 1700000000000L)
            .put("startClock", 30)
            .put("playClock", 15)
            .put("gameMetaURL", "https://games.ggp.org/base/games/ticTacToe/v0/")
            .put("playerNamesFromHost", new external.JSON.JSONArray().put("p1").put("p2"))
            .put("isCompleted", true);
        org.ggp.cloud.security.MatchSignatures.signJson(a1, kp.thePublicKey, kp.thePrivateKey);
        assertTrue(a1.getString("matchHostSignature").startsWith("A1"));
        var a1Entity = CondensedMatchCodec.fromFullMatchJson(key, "https://matches.ggp.org/matches/signed123/", a1.toString());
        assertEquals("tiltyard.ticTacToe.a1", a1Entity.getString("matchId"));

        a1.put("isCompleted", false);
        org.junit.jupiter.api.Assertions.assertThrows(
            CondensedMatchCodec.InvalidSignatureException.class,
            () -> CondensedMatchCodec.fromFullMatchJson(key, "https://matches.ggp.org/matches/signed123/", a1.toString())
        );
    }

    @Test
    void tracksPerPlayerErrorCountsInCondensedMatch() throws Exception {
        var key = com.google.cloud.datastore.Key.newBuilder(
            "test-project",
            CondensedMatchCodec.KIND,
            "https://matches.ggp.org/matches/errcounts1/"
        ).build();
        String json = """
            {
              "matchId": "tiltyard.madBishops.err",
              "startTime": 1700000000000,
              "startClock": 30,
              "playClock": 15,
              "gameMetaURL": "https://games.ggp.org/base/games/madBishops/v0/",
              "playerNamesFromHost": ["Webplayer-3", "Webplayer-1"],
              "moves": [["a", "noop"], ["b", "noop"], ["noop", "c"], ["d", "noop"]],
              "errors": [
                ["TO", ""],
                ["IL (move 1 2)", ""],
                ["", "CE HTTP 500"],
                ["IL (move 3 4)", ""]
              ],
              "isCompleted": true
            }
            """;
        var entity = CondensedMatchCodec.fromFullMatchJson(key, "https://matches.ggp.org/matches/errcounts1/", json);
        var node = CondensedMatchCodec.toJson(entity);
        assertEquals(true, node.get("hasErrors").asBoolean());
        assertEquals(true, node.get("hasErrorsForPlayer").get(0).asBoolean());
        assertEquals(true, node.get("hasErrorsForPlayer").get(1).asBoolean());
        assertEquals(1, node.get("timeoutCountsForPlayer").get(0).asInt());
        assertEquals(0, node.get("timeoutCountsForPlayer").get(1).asInt());
        assertEquals(2, node.get("illegalCountsForPlayer").get(0).asInt());
        assertEquals(0, node.get("illegalCountsForPlayer").get(1).asInt());
        assertEquals(0, node.get("commErrorCountsForPlayer").get(0).asInt());
        assertEquals(1, node.get("commErrorCountsForPlayer").get(1).asInt());

        String cleanJson = """
            {
              "matchId": "tiltyard.ticTacToe.clean",
              "startTime": 1700000000000,
              "startClock": 30,
              "playClock": 15,
              "gameMetaURL": "https://games.ggp.org/base/games/ticTacToe/v0/",
              "playerNamesFromHost": ["Webplayer-1", "Webplayer-2"],
              "moves": [["a", "noop"]],
              "errors": [["", ""]],
              "isCompleted": true
            }
            """;
        var cleanEntity = CondensedMatchCodec.fromFullMatchJson(key, "https://matches.ggp.org/matches/clean1/", cleanJson);
        var cleanNode = CondensedMatchCodec.toJson(cleanEntity);
        assertEquals(false, cleanNode.get("hasErrors").asBoolean());
        assertTrue(!cleanNode.has("timeoutCountsForPlayer"));
    }

    @Test
    void buildsHourlyBucketsAndAppliesTwoHourAbandonedRule() {
        long oneHour = 3_600_000L;
        long currentHourStart = 1_767_000_000_000L - (1_767_000_000_000L % oneHour);
        long now = currentHourStart + 45L * 60_000L; // 45m into current hour
        long windowStart = currentHourStart - 167L * oneHour;

        // 1. Completed match in bucket 100
        var completed = com.google.cloud.datastore.Entity.newBuilder(
            com.google.cloud.datastore.Key.newBuilder("test-project", CondensedMatchCodec.KIND, "m1").build()
        )
            .set("startTime", windowStart + 100L * oneHour + 10L * 60_000L)
            .set("matchLength", 60_000L)
            .set("isCompleted", true)
            .set("isAborted", false)
            .set("gameMetaURL", "https://games.ggp.org/base/games/ticTacToe/v0/")
            .build();

        // 2. Aborted match in same bucket 100
        var aborted = com.google.cloud.datastore.Entity.newBuilder(
            com.google.cloud.datastore.Key.newBuilder("test-project", CondensedMatchCodec.KIND, "m2").build()
        )
            .set("startTime", windowStart + 100L * oneHour + 20L * 60_000L)
            .set("matchLength", 30_000L)
            .set("isCompleted", false)
            .set("isAborted", true)
            .set("gameMetaURL", "https://games.ggp.org/base/games/hex/v0/")
            .build();

        // 3. Unfinished match idle for 3 hours (between 2h and 6h) -> MUST be abandoned
        var abandoned = com.google.cloud.datastore.Entity.newBuilder(
            com.google.cloud.datastore.Key.newBuilder("test-project", CondensedMatchCodec.KIND, "m3").build()
        )
            .set("startTime", now - 3L * oneHour)
            .set("matchLength", 0L)
            .set("isCompleted", false)
            .set("isAborted", false)
            .set("gameMetaURL", "https://games.ggp.org/base/games/connectFour/v0/")
            .build();

        // 4. Unfinished match started 4h ago, but matchLength=3.5h -> last activity 30m ago -> MUST be inProgress
        var longRunning = com.google.cloud.datastore.Entity.newBuilder(
            com.google.cloud.datastore.Key.newBuilder("test-project", CondensedMatchCodec.KIND, "m4").build()
        )
            .set("startTime", now - 4L * oneHour)
            .set("matchLength", 210L * 60_000L)
            .set("isCompleted", false)
            .set("isAborted", false)
            .set("gameMetaURL", "https://games.ggp.org/base/games/checkers/v0/")
            .build();

        // 5. Unfinished match started 45m ago in current hour (bucket 167) -> MUST be inProgress
        var active = com.google.cloud.datastore.Entity.newBuilder(
            com.google.cloud.datastore.Key.newBuilder("test-project", CondensedMatchCodec.KIND, "m5").build()
        )
            .set("startTime", currentHourStart)
            .set("matchLength", 0L)
            .set("isCompleted", false)
            .set("isAborted", false)
            .set("gameMetaURL", "https://games.ggp.org/base/games/breakthrough/v0/")
            .build();

        var report = ReportService.buildHostReportFromEntities(
            "tiltyard",
            CondensedMatchCodec.TILTYARD_HOST_HASH,
            now,
            List.of(completed, aborted, abandoned, longRunning, active)
        );

        assertEquals(5, report.get("totalMatches").asInt());
        assertEquals(1, report.get("completedMatches").asInt());
        assertEquals(2, report.get("inProgressMatches").asInt());
        assertEquals(1, report.get("abandonedMatches").asInt());
        assertEquals(1, report.get("abortedMatches").asInt());

        var buckets = report.get("hourlyBuckets");
        assertEquals(168, buckets.size());
        assertEquals(windowStart, buckets.get(0).get("hourStartMs").asLong());
        assertEquals(currentHourStart, buckets.get(167).get("hourStartMs").asLong());

        assertEquals(1, buckets.get(100).get("completed").asInt());
        assertEquals(1, buckets.get(100).get("aborted").asInt());
        assertEquals(0, buckets.get(100).get("inProgress").asInt());
        assertEquals(0, buckets.get(100).get("abandoned").asInt());
        assertEquals(1, buckets.get(167).get("inProgress").asInt());

        int sumCompleted = 0;
        int sumInProgress = 0;
        int sumAbandoned = 0;
        int sumAborted = 0;
        for (var b : buckets) {
            sumCompleted += b.get("completed").asInt();
            sumInProgress += b.get("inProgress").asInt();
            sumAbandoned += b.get("abandoned").asInt();
            sumAborted += b.get("aborted").asInt();
        }
        assertEquals(report.get("completedMatches").asInt(), sumCompleted);
        assertEquals(report.get("inProgressMatches").asInt(), sumInProgress);
        assertEquals(report.get("abandonedMatches").asInt(), sumAbandoned);
        assertEquals(report.get("abortedMatches").asInt(), sumAborted);
        assertEquals(
            report.get("totalMatches").asInt(),
            sumCompleted + sumInProgress + sumAbandoned + sumAborted
        );
    }
}
