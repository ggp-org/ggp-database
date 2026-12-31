package org.ggp.database;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.cloud.datastore.Datastore;
import com.google.cloud.datastore.Entity;
import com.google.cloud.datastore.EntityQuery;
import com.google.cloud.datastore.Key;
import com.google.cloud.datastore.Query;
import com.google.cloud.datastore.QueryResults;
import com.google.cloud.datastore.StructuredQuery.PropertyFilter;
import com.google.cloud.datastore.StringValue;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.ggp.cloud.compression.StringCompressor;
import org.ggp.cloud.datastore.DatastoreClients;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Cloud Run Job entrypoint replacing the retired App Engine B8 backend / Hadoop MapReduce stats pipeline.
 * Streams {@code CondensedMatch} entities from Cloud Datastore, aggregates overall counts, and writes
 * a {@code FinalOverallStats} snapshot (compressing via {@link StringCompressor} with GCS overflow).
 *
 * <p>Run via: {@code java -cp /app/app.jar org.ggp.database.StatsJobMain}
 */
public final class StatsJobMain {
    private static final Logger LOG = LoggerFactory.getLogger(StatsJobMain.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int INLINE_MAX_BYTES = 800_000;

    private StatsJobMain() {}

    public static final class OverallAccumulator {
        private final String hostHash;
        private long totalMatches;
        private long completedMatches;
        private long abortedMatches;
        private long matchesWithErrors;
        private long minStartTime = Long.MAX_VALUE;
        private long maxStartTime = Long.MIN_VALUE;
        private final Set<String> games = new HashSet<>();
        private final Set<String> players = new HashSet<>();
        private final Set<String> tournaments = new HashSet<>();
        private final Map<String, Long> gameCounts = new HashMap<>();

        public OverallAccumulator(String hostHash) {
            this.hostHash = hostHash;
        }

        public void record(Entity entity) {
            totalMatches++;
            if (DatastoreClients.getBooleanOrDefault(entity, "isCompleted", false)) {
                completedMatches++;
            }
            if (DatastoreClients.getBooleanOrDefault(entity, "isAborted", false)) {
                abortedMatches++;
            }
            if (DatastoreClients.getBooleanOrDefault(entity, "hasErrors", false)) {
                matchesWithErrors++;
            }
            DatastoreClients.getLong(entity, "startTime").ifPresent(ts -> {
                if (ts > 0) {
                    minStartTime = Math.min(minStartTime, ts);
                    maxStartTime = Math.max(maxStartTime, ts);
                }
            });
            String gameUrl = DatastoreClients.getStringOrDefault(entity, "gameMetaURL", "");
            if (!gameUrl.isBlank()) {
                games.add(gameUrl);
                gameCounts.merge(gameUrl, 1L, Long::sum);
            }
            List<String> names = DatastoreClients.getStringList(entity, "playerNamesFromHost");
            for (String p : names) {
                if (p != null && !p.isBlank()) {
                    players.add(p);
                }
            }
            String tourney = DatastoreClients.getStringOrDefault(entity, "tournamentNameFromHost", "");
            if (!tourney.isBlank()) {
                tournaments.add(tourney);
            }
        }

        public ObjectNode toJson() {
            ObjectNode root = MAPPER.createObjectNode();
            root.put("hostHash", hostHash);
            root.put("generatedAt", Instant.now().toString());
            root.put("totalMatches", totalMatches);
            root.put("completedMatches", completedMatches);
            root.put("abortedMatches", abortedMatches);
            root.put("matchesWithErrors", matchesWithErrors);
            root.put("uniqueGames", games.size());
            root.put("uniquePlayers", players.size());
            root.put("uniqueTournaments", tournaments.size());
            if (minStartTime != Long.MAX_VALUE) {
                root.put("earliestMatchTime", minStartTime);
            }
            if (maxStartTime != Long.MIN_VALUE) {
                root.put("latestMatchTime", maxStartTime);
            }
            return root;
        }
    }

    public static void main(String[] args) {
        DatabaseConfig config = DatabaseConfig.fromEnv();
        String targetHostHash = System.getenv().getOrDefault(
            "GGP_STATS_HOST_HASH",
            CondensedMatchCodec.TILTYARD_HOST_HASH
        ).trim();
        boolean dryRun = Boolean.parseBoolean(System.getenv().getOrDefault("GGP_STATS_DRY_RUN", "false"));

        LOG.info("Starting StatsJobMain (project={}, hostHash={}, dryRun={})",
            config.projectId(), targetHostHash, dryRun);

        Datastore datastore = DatastoreClients.createDefault();
        Storage storage = StorageOptions.getDefaultInstance().getService();

        OverallAccumulator acc = new OverallAccumulator(targetHostHash);
        EntityQuery.Builder qb = Query.newEntityQueryBuilder()
            .setKind(CondensedMatchCodec.KIND);
        if (!targetHostHash.isEmpty()) {
            qb.setFilter(PropertyFilter.eq("hashedMatchHostPK", targetHostHash));
        }
        QueryResults<Entity> results = datastore.run(qb.build());
        long scanned = 0;
        while (results.hasNext()) {
            Entity entity = results.next();
            scanned++;
            acc.record(entity);
            if (scanned % 50_000 == 0) {
                LOG.info("Scanned {} CondensedMatch entities (matched {})", scanned, acc.totalMatches);
            }
        }

        ObjectNode summary = acc.toJson();
        LOG.info("StatsJobMain finished scan: scanned={}, summary={}", scanned, summary);

        if (dryRun) {
            LOG.info("Dry-run mode enabled; skipping Datastore/GCS write.");
            return;
        }

        String statsKeyName = targetHostHash + "_modern_summary";
        String compressed = StringCompressor.compress(summary.toString());
        byte[] compressedBytes = compressed.getBytes(StandardCharsets.UTF_8);

        Key key = datastore.newKeyFactory().setKind("FinalOverallStats").newKey(statsKeyName);
        if (compressedBytes.length <= INLINE_MAX_BYTES) {
            Entity statsEntity = Entity.newBuilder(key)
                .set("theData", StringValue.newBuilder(compressed).setExcludeFromIndexes(true).build())
                .build();
            datastore.put(statsEntity);
            LOG.info("Wrote inline FinalOverallStats/{} ({} bytes compressed)", statsKeyName, compressedBytes.length);
        } else {
            BlobId blobId = BlobId.of(config.storedJsonBucket(), statsKeyName);
            storage.create(BlobInfo.newBuilder(blobId).setContentType("text/plain; charset=utf-8").build(), compressedBytes);
            Entity markerEntity = Entity.newBuilder(key)
                .set("theData", StringValue.newBuilder("").setExcludeFromIndexes(true).build())
                .build();
            datastore.put(markerEntity);
            LOG.info("Wrote overflow FinalOverallStats/{} to gs://{}/{} ({} bytes compressed)",
                statsKeyName, config.storedJsonBucket(), statsKeyName, compressedBytes.length);
        }
    }
}
