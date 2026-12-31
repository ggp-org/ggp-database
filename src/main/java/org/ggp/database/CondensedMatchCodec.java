package org.ggp.database;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.cloud.Timestamp;
import com.google.cloud.datastore.BooleanValue;
import com.google.cloud.datastore.Entity;
import com.google.cloud.datastore.Key;
import com.google.cloud.datastore.ListValue;
import com.google.cloud.datastore.LongValue;
import com.google.cloud.datastore.StringValue;
import com.google.cloud.datastore.Value;
import com.google.cloud.datastore.ValueType;
import external.JSON.JSONArray;
import external.JSON.JSONException;
import external.JSON.JSONObject;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.ggp.base.util.crypto.BaseHashing;
import org.ggp.cloud.datastore.DatastoreClients;
import org.ggp.cloud.security.MatchSignatures;

/**
 * Translates between legacy JDO {@code CondensedMatch} Datastore entities and JSON,
 * and validates cryptographic match-host signatures via unmodified ggp-base.
 */
public final class CondensedMatchCodec {
    public static final String KIND = "CondensedMatch";
    public static final String TILTYARD_HOST_HASH = "90bd08a7df7b8113a45f1e537c1853c3974006b2";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private CondensedMatchCodec() {}

    public static ObjectNode toJson(Entity entity) {
        ObjectNode node = MAPPER.createObjectNode();
        String matchUrl = entity.getKey().hasName()
            ? entity.getKey().getName()
            : DatastoreClients.getStringOrDefault(entity, "matchURL", "");
        node.put("matchURL", matchUrl);
        putIfPresentString(node, entity, "matchId");
        DatastoreClients.getLong(entity, "startTime").ifPresent(v -> node.put("startTime", v));
        putIfPresentString(node, entity, "randomToken");
        putIfPresentString(node, entity, "hashedMatchHostPK");
        DatastoreClients.getLong(entity, "startClock").ifPresent(v -> node.put("startClock", v));
        DatastoreClients.getLong(entity, "playClock").ifPresent(v -> node.put("playClock", v));
        DatastoreClients.getLong(entity, "moveCount").ifPresent(v -> node.put("moveCount", v));
        DatastoreClients.getLong(entity, "matchLength").ifPresent(v -> node.put("matchLength", v));
        DatastoreClients.getLong(entity, "matchRoles").ifPresent(v -> node.put("matchRoles", v));
        DatastoreClients.getBoolean(entity, "hasErrors").ifPresent(v -> node.put("hasErrors", v));
        DatastoreClients.getBoolean(entity, "allErrors").ifPresent(v -> node.put("allErrors", v));
        DatastoreClients.getBoolean(entity, "allErrorsForSomePlayer").ifPresent(v -> node.put("allErrorsForSomePlayer", v));
        DatastoreClients.getBoolean(entity, "isCompleted").ifPresent(v -> node.put("isCompleted", v));
        DatastoreClients.getBoolean(entity, "isAborted").ifPresent(v -> node.put("isAborted", v));
        putIfPresentString(node, entity, "gameMetaURL");
        putIfPresentString(node, entity, "tournamentNameFromHost");
        DatastoreClients.getBoolean(entity, "scrambled").ifPresent(v -> node.put("scrambled", v));
        if (entity.contains("weight") && !entity.isNull("weight") && entity.getValue("weight").getType() == ValueType.DOUBLE) {
            node.put("weight", entity.getDouble("weight"));
        }
        DatastoreClients.getInstant(entity, "lastUpdated").ifPresent(ts -> node.put("lastUpdated", ts.toEpochMilli()));

        List<String> players = DatastoreClients.getStringList(entity, "playerNamesFromHost");
        if (!players.isEmpty()) {
            ArrayNode arr = node.putArray("playerNamesFromHost");
            players.forEach(arr::add);
        }
        copyBoolList(node, entity, "isPlayerHuman");
        copyBoolList(node, entity, "allErrorsForPlayer");
        copyBoolList(node, entity, "hasErrorsForPlayer");
        copyLongList(node, entity, "timeoutCountsForPlayer");
        copyLongList(node, entity, "illegalCountsForPlayer");
        copyLongList(node, entity, "commErrorCountsForPlayer");
        copyLongList(node, entity, "goalValues");
        return node;
    }

    /**
     * Verifies signature (if signed) and builds a legacy-compatible {@code CondensedMatch} entity.
     */
    public static Entity fromFullMatchJson(Key key, String matchUrl, String rawFullJson)
        throws JSONException, InvalidSignatureException {
        JSONObject full = new JSONObject(rawFullJson);
        if (MatchSignatures.isSignedJson(full)) {
            if (!MatchSignatures.verifySignedJson(full)) {
                throw new InvalidSignatureException("Match signature invalid");
            }
        } else if (full.has("matchHostPK")) {
            throw new InvalidSignatureException("Match declares matchHostPK without signature");
        }

        JSONArray moves = full.optJSONArray("moves");
        int moveCount = moves != null ? moves.length() : 0;
        int matchRoles = 0;
        if (moveCount > 0 && moves.optJSONArray(0) != null) {
            matchRoles = moves.getJSONArray(0).length();
        } else if (full.has("errors") && full.getJSONArray("errors").length() > 0) {
            matchRoles = full.getJSONArray("errors").getJSONArray(0).length();
        } else if (full.has("playerNamesFromHost")) {
            matchRoles = full.getJSONArray("playerNamesFromHost").length();
        }

        long matchLength = 0;
        JSONArray stateTimes = full.optJSONArray("stateTimes");
        if (stateTimes != null && stateTimes.length() >= 2) {
            matchLength = stateTimes.getLong(stateTimes.length() - 1) - stateTimes.getLong(0);
        }

        String hashedHostPk = full.has("matchHostPK")
            ? BaseHashing.computeSHA1Hash(full.getString("matchHostPK"))
            : null;

        boolean allErrors = false;
        boolean hasErrors = false;
        boolean allErrorsForSomePlayer = false;
        List<Boolean> allErrorsForPlayer = new ArrayList<>();
        List<Boolean> hasErrorsForPlayer = new ArrayList<>();
        long[] timeoutCountsForPlayer = new long[matchRoles];
        long[] illegalCountsForPlayer = new long[matchRoles];
        long[] commErrorCountsForPlayer = new long[matchRoles];
        for (int i = 0; i < matchRoles; i++) {
            allErrorsForPlayer.add(true);
            hasErrorsForPlayer.add(false);
        }
        boolean anyErrorCandidate = false;
        if (full.has("errors")) {
            allErrors = matchRoles > 0;
            JSONArray errors = full.getJSONArray("errors");
            for (int i = 0; i < errors.length(); i++) {
                JSONArray row = errors.getJSONArray(i);
                for (int j = 0; j < Math.min(row.length(), matchRoles); j++) {
                    anyErrorCandidate = true;
                    String raw = row.optString(j, "");
                    String trimmed = raw == null ? "" : raw.trim();
                    if (trimmed.isEmpty()) {
                        allErrors = false;
                        allErrorsForPlayer.set(j, false);
                    } else {
                        hasErrors = true;
                        hasErrorsForPlayer.set(j, true);
                        String upper = trimmed.toUpperCase(java.util.Locale.ROOT);
                        if (upper.equals("TO") || upper.startsWith("TO ")
                            || upper.equals("TIMEOUT") || upper.startsWith("TIMEOUT ")) {
                            timeoutCountsForPlayer[j]++;
                        } else if (upper.equals("IL") || upper.startsWith("IL ")
                            || upper.equals("ILLEGAL") || upper.startsWith("ILLEGAL ")) {
                            illegalCountsForPlayer[j]++;
                        } else if (upper.equals("CE") || upper.startsWith("CE ")) {
                            commErrorCountsForPlayer[j]++;
                        }
                    }
                }
            }
        }
        if (!anyErrorCandidate) {
            allErrors = false;
            for (int i = 0; i < matchRoles; i++) {
                allErrorsForPlayer.set(i, false);
            }
        }
        for (boolean b : allErrorsForPlayer) {
            if (b) allErrorsForSomePlayer = true;
        }

        Entity.Builder b = Entity.newBuilder(key)
            .set("matchURL", StringValue.newBuilder(matchUrl).setExcludeFromIndexes(true).build())
            .set("matchId", full.getString("matchId"))
            .set("startTime", full.getLong("startTime"))
            .set("randomToken", StringValue.newBuilder(full.optString("randomToken", "")).setExcludeFromIndexes(true).build())
            .set("startClock", LongValue.newBuilder(full.getInt("startClock")).setExcludeFromIndexes(true).build())
            .set("playClock", LongValue.newBuilder(full.getInt("playClock")).setExcludeFromIndexes(true).build())
            .set("moveCount", LongValue.newBuilder(moveCount).setExcludeFromIndexes(true).build())
            .set("matchLength", LongValue.newBuilder(matchLength).setExcludeFromIndexes(true).build())
            .set("matchRoles", LongValue.newBuilder(matchRoles).setExcludeFromIndexes(true).build())
            .set("hasErrors", BooleanValue.newBuilder(hasErrors).setExcludeFromIndexes(true).build())
            .set("allErrors", BooleanValue.newBuilder(allErrors).setExcludeFromIndexes(true).build())
            .set("allErrorsForSomePlayer", BooleanValue.newBuilder(allErrorsForSomePlayer).setExcludeFromIndexes(true).build())
            .set("isCompleted", full.optBoolean("isCompleted", false))
            .set("isAborted", full.optBoolean("isAborted", false))
            .set("gameMetaURL", full.getString("gameMetaURL"))
            .set("lastUpdated", com.google.cloud.datastore.TimestampValue.newBuilder(
                Timestamp.ofTimeSecondsAndNanos(Instant.now().getEpochSecond(), 0)).setExcludeFromIndexes(true).build());

        if (hashedHostPk != null) b.set("hashedMatchHostPK", hashedHostPk);
        if (full.has("tournamentNameFromHost")) b.set("tournamentNameFromHost", full.getString("tournamentNameFromHost"));
        if (full.has("scrambled")) {
            b.set("scrambled", BooleanValue.newBuilder(full.getBoolean("scrambled")).setExcludeFromIndexes(true).build());
        }
        if (full.has("weight")) {
            b.set("weight", com.google.cloud.datastore.DoubleValue.newBuilder(full.getDouble("weight")).setExcludeFromIndexes(true).build());
        }

        if (full.has("playerNamesFromHost")) {
            JSONArray arr = full.getJSONArray("playerNamesFromHost");
            List<Value<?>> values = new ArrayList<>();
            for (int i = 0; i < arr.length(); i++) values.add(StringValue.of(arr.getString(i)));
            b.set("playerNamesFromHost", ListValue.of(values));
        }
        if (full.has("goalValues")) {
            JSONArray arr = full.getJSONArray("goalValues");
            List<Value<?>> values = new ArrayList<>();
            for (int i = 0; i < arr.length(); i++) {
                values.add(LongValue.newBuilder(arr.getLong(i)).setExcludeFromIndexes(true).build());
            }
            b.set("goalValues", ListValue.of(values));
        }
        if (full.has("isPlayerHuman")) {
            JSONArray arr = full.getJSONArray("isPlayerHuman");
            List<Value<?>> values = new ArrayList<>();
            for (int i = 0; i < arr.length(); i++) {
                values.add(BooleanValue.newBuilder(arr.getBoolean(i)).setExcludeFromIndexes(true).build());
            }
            b.set("isPlayerHuman", ListValue.of(values));
        }
        b.set("allErrorsForPlayer", toUnindexedBoolList(allErrorsForPlayer));
        b.set("hasErrorsForPlayer", toUnindexedBoolList(hasErrorsForPlayer));
        if (hasErrors) {
            b.set("timeoutCountsForPlayer", toUnindexedLongList(timeoutCountsForPlayer));
            b.set("illegalCountsForPlayer", toUnindexedLongList(illegalCountsForPlayer));
            b.set("commErrorCountsForPlayer", toUnindexedLongList(commErrorCountsForPlayer));
        }
        return b.build();
    }

    private static ListValue toUnindexedBoolList(List<Boolean> list) {
        List<Value<?>> values = new ArrayList<>(list.size());
        for (Boolean v : list) {
            values.add(BooleanValue.newBuilder(v).setExcludeFromIndexes(true).build());
        }
        return ListValue.of(values);
    }

    private static ListValue toUnindexedLongList(long[] list) {
        List<Value<?>> values = new ArrayList<>(list.length);
        for (long v : list) {
            values.add(LongValue.newBuilder(v).setExcludeFromIndexes(true).build());
        }
        return ListValue.of(values);
    }

    private static void putIfPresentString(ObjectNode node, Entity entity, String field) {
        DatastoreClients.getString(entity, field).ifPresent(v -> node.put(field, v));
    }

    private static void copyBoolList(ObjectNode node, Entity entity, String field) {
        if (!entity.contains(field) || entity.isNull(field) || entity.getValue(field).getType() != ValueType.LIST) {
            return;
        }
        ArrayNode arr = node.putArray(field);
        for (Value<?> v : ((ListValue) entity.getValue(field)).get()) {
            if (v.getType() == ValueType.BOOLEAN) {
                arr.add((Boolean) v.get());
            }
        }
    }

    private static void copyLongList(ObjectNode node, Entity entity, String field) {
        if (!entity.contains(field) || entity.isNull(field) || entity.getValue(field).getType() != ValueType.LIST) {
            return;
        }
        ArrayNode arr = node.putArray(field);
        for (Value<?> v : ((ListValue) entity.getValue(field)).get()) {
            if (v.getType() == ValueType.LONG) {
                arr.add((Long) v.get());
            }
        }
    }

    public static final class InvalidSignatureException extends Exception {
        public InvalidSignatureException(String message) {
            super(message);
        }
    }
}
