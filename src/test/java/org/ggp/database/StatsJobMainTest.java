package org.ggp.database;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.cloud.datastore.Entity;
import com.google.cloud.datastore.FullEntity;
import com.google.cloud.datastore.Key;
import com.google.cloud.datastore.ListValue;
import com.google.cloud.datastore.StringValue;
import org.ggp.cloud.compression.StringCompressor;
import org.junit.jupiter.api.Test;

class StatsJobMainTest {
    @Test
    void aggregatesCountsAndRoundTripsCompression() {
        StatsJobMain.OverallAccumulator acc = new StatsJobMain.OverallAccumulator(CondensedMatchCodec.TILTYARD_HOST_HASH);
        Key k1 = Key.newBuilder("ggp-database", "CondensedMatch", "https://matches.ggp.org/matches/m1/").build();
        Entity m1 = Entity.newBuilder(k1)
            .set("isCompleted", true)
            .set("isAborted", false)
            .set("hasErrors", false)
            .set("startTime", 1700000000000L)
            .set("gameMetaURL", "https://games.ggp.org/base/games/ticTacToe/v0/")
            .set("playerNamesFromHost", ListValue.of(StringValue.of("BotA"), StringValue.of("BotB")))
            .set("tournamentNameFromHost", "tiltyard_continuous")
            .build();
        Key k2 = Key.newBuilder("ggp-database", "CondensedMatch", "https://matches.ggp.org/matches/m2/").build();
        Entity m2 = Entity.newBuilder(k2)
            .set("isCompleted", false)
            .set("isAborted", true)
            .set("hasErrors", true)
            .set("startTime", 1700000050000L)
            .set("gameMetaURL", "https://games.ggp.org/base/games/connectFour/v0/")
            .set("playerNamesFromHost", ListValue.of(StringValue.of("BotA"), StringValue.of("BotC")))
            .build();

        acc.record(m1);
        acc.record(m2);

        ObjectNode json = acc.toJson();
        assertEquals(2, json.path("totalMatches").asLong());
        assertEquals(1, json.path("completedMatches").asLong());
        assertEquals(1, json.path("abortedMatches").asLong());
        assertEquals(1, json.path("matchesWithErrors").asLong());
        assertEquals(2, json.path("uniqueGames").asLong());
        assertEquals(3, json.path("uniquePlayers").asLong());
        assertEquals(1, json.path("uniqueTournaments").asLong());
        assertEquals(1700000000000L, json.path("earliestMatchTime").asLong());
        assertEquals(1700000050000L, json.path("latestMatchTime").asLong());

        String compressed = StringCompressor.compress(json.toString());
        String decompressed = StringCompressor.decompress(compressed);
        assertEquals(json.toString(), decompressed);
    }
}
