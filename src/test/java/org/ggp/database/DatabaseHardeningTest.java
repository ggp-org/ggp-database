package org.ggp.database;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.cloud.datastore.Entity;
import com.google.cloud.datastore.Key;
import external.JSON.JSONArray;
import external.JSON.JSONObject;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import org.junit.jupiter.api.Test;

class DatabaseHardeningTest {
    @Test
    void condensedMatchCodecExcludesUnqueriedPropertiesAndKeepsQueriedFieldsIndexed() throws Exception {
        Key key = Key.newBuilder("test-project", CondensedMatchCodec.KIND, "https://matches.ggp.org/matches/k1/").build();
        JSONObject full = new JSONObject();
        full.put("matchId", "m-1");
        full.put("startTime", 1_700_000_000_000L);
        full.put("randomToken", "tok-123456789012");
        full.put("startClock", 10);
        full.put("playClock", 5);
        full.put("isCompleted", true);
        full.put("isAborted", false);
        full.put("gameMetaURL", "https://games.ggp.org/base/games/ticTacToe/v0/");
        full.put("tournamentNameFromHost", "tiltyard_continuous");
        full.put("scrambled", true);
        full.put("weight", 1.5);
        full.put("playerNamesFromHost", new JSONArray().put("BotA").put("BotB"));
        full.put("moves", new JSONArray().put(new JSONArray().put("mark").put("noop")));
        full.put("stateTimes", new JSONArray().put(1000L).put(2000L));

        Entity entity = CondensedMatchCodec.fromFullMatchJson(key, "https://matches.ggp.org/matches/k1/", full.toString());

        // Queried fields MUST remain indexed
        for (String indexedProp : List.of("matchId", "startTime", "isCompleted", "isAborted", "gameMetaURL", "tournamentNameFromHost")) {
            assertFalse(entity.getValue(indexedProp).excludeFromIndexes(), indexedProp + " must be indexed");
        }
        assertFalse(entity.getValue("playerNamesFromHost").excludeFromIndexes(), "playerNamesFromHost list must remain indexed");

        // Unqueried properties MUST be excluded from indexes
        for (String unindexedProp : List.of(
            "matchURL", "randomToken", "startClock", "playClock", "moveCount", "matchLength",
            "matchRoles", "hasErrors", "allErrors", "allErrorsForSomePlayer", "scrambled", "weight", "lastUpdated"
        )) {
            assertTrue(entity.getValue(unindexedProp).excludeFromIndexes(), unindexedProp + " must be excluded from indexes");
        }
    }

    @Test
    void gameMetaSchemeVariantsCoversHttpAndHttps() {
        assertEquals(
            List.of("http://games.ggp.org/base/games/ticTacToe/v0/", "https://games.ggp.org/base/games/ticTacToe/v0/"),
            MatchQueryService.gameMetaSchemeVariants("http://games.ggp.org/base/games/ticTacToe/v0/")
        );
        assertEquals(
            List.of("https://games.ggp.org/base/games/ticTacToe/v0/", "http://games.ggp.org/base/games/ticTacToe/v0/"),
            MatchQueryService.gameMetaSchemeVariants("https://games.ggp.org/base/games/ticTacToe/v0/")
        );
    }

    @Test
    void bulkRateLimitAndSseValidationAndPubSubPoisonAckWork() throws Exception {
        DatabaseConfig cfg = new DatabaseConfig(
            0, "test-project", "test-bucket", "https://aud.example", List.of("push@example.com"),
            "https://tiltyard.ggp.org", "https://matches.ggp.org", 120, 2, 1
        );
        DatabaseServer server = new DatabaseServer(cfg, null, null);
        var javalin = server.start(0);
        try {
            String base = "http://127.0.0.1:" + javalin.port();
            HttpClient client = HttpClient.newHttpClient();

            // Disallowed SSE topic returns 400
            HttpResponse<String> badSse = client.send(
                HttpRequest.newBuilder(URI.create(base + "/events/query/arbitrary,topic")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(400, badSse.statusCode());

            // Bulk endpoint rate limit (2/min) allows 2 requests and rejects 3rd with 429
            for (int i = 0; i < 2; i++) {
                HttpResponse<String> ok = client.send(
                    HttpRequest.newBuilder(URI.create(base + "/query/export1000")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()
                );
                assertEquals(200, ok.statusCode());
                assertEquals("GET, HEAD, OPTIONS", ok.headers().firstValue("Access-Control-Allow-Methods").orElse(""));
            }
            HttpResponse<String> limited = client.send(
                HttpRequest.newBuilder(URI.create(base + "/query/export1000")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(429, limited.statusCode());
            assertTrue(DatabaseServer.isBulkQueryRpc("filter,recent1000,all"));
            assertFalse(DatabaseServer.isBulkQueryRpc("filter,recent,all"));

            // Unauthenticated Pub/Sub push fails closed with 401
            HttpResponse<String> unauth = client.send(
                HttpRequest.newBuilder(URI.create(base + "/internal/pubsub/matches"))
                    .POST(HttpRequest.BodyPublishers.ofString("{}"))
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(401, unauth.statusCode());
        } finally {
            server.stop();
        }
    }
}
