package org.ggp.database;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.cloud.datastore.Datastore;
import com.google.cloud.datastore.Entity;
import com.google.cloud.datastore.NullValue;
import com.google.cloud.datastore.Query;
import com.google.cloud.datastore.QueryResults;
import com.google.cloud.datastore.StructuredQuery.CompositeFilter;
import com.google.cloud.datastore.StructuredQuery.Filter;
import com.google.cloud.datastore.StructuredQuery.PropertyFilter;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.ggp.cloud.datastore.DatastoreClients;

/**
 * Web-based host activity report generator (replaces retired GAE Mail API daily emails).
 */
public final class ReportService {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final long ONE_HOUR_MS = 3_600_000L;
    private static final int WINDOW_HOURS = 168;
    private static final long TWO_HOURS_MS = 7_200_000L;
    private static final Map<String, String> KNOWN_HOSTS = Map.of(
        "tiltyard", "90bd08a7df7b8113a45f1e537c1853c3974006b2",
        "dresden", "f69721b2f73839e513eed991e96824f1af218ac1",
        "artemis", "5bc94f8e793772e8585a444f2fc95d2ac087fed0",
        "sample", "0ca7065b86d7646166d86233f9e23ac47d8320d4",
        "cs227b", "52bd081857f677a2432837fcf2f7d73a4e6b30d7"
    );

    private static final long REPORT_CACHE_TTL_MS = 60_000L;
    private static final int MAX_REPORT_ENTITIES = 5_000;
    private final java.util.concurrent.ConcurrentHashMap<String, CachedReport> reportCache =
        new java.util.concurrent.ConcurrentHashMap<>();

    private record CachedReport(ObjectNode report, long expiresAtMs) {}

    private final Datastore datastore;

    public ReportService(Datastore datastore) {
        this.datastore = datastore;
    }

    public ObjectNode buildHostReport(String hostOrHash) {
        String normalized = hostOrHash == null ? "" : hostOrHash.trim().toLowerCase(Locale.ROOT);
        String hash = KNOWN_HOSTS.getOrDefault(normalized, hostOrHash == null ? "" : hostOrHash.trim());
        long now = System.currentTimeMillis();
        CachedReport cached = reportCache.get(hash);
        if (cached != null && now < cached.expiresAtMs()) {
            return cached.report();
        }

        long currentHourStartMs = (now / ONE_HOUR_MS) * ONE_HOUR_MS;
        long windowStartMs = currentHourStartMs - (WINDOW_HOURS - 1L) * ONE_HOUR_MS;

        if (datastore == null) {
            return buildHostReportFromEntities(hostOrHash, hash, now, List.of());
        }

        Filter filter;
        if ("all".equals(normalized)) {
            filter = PropertyFilter.ge("startTime", windowStartMs);
        } else if ("unsigned".equals(normalized)) {
            filter = CompositeFilter.and(
                PropertyFilter.eq("hashedMatchHostPK", new NullValue()),
                PropertyFilter.ge("startTime", windowStartMs)
            );
        } else {
            filter = CompositeFilter.and(
                PropertyFilter.eq("hashedMatchHostPK", hash),
                PropertyFilter.ge("startTime", windowStartMs)
            );
        }
        Query<Entity> query = Query.newEntityQueryBuilder()
            .setKind(CondensedMatchCodec.KIND)
            .setFilter(filter)
            .setLimit(MAX_REPORT_ENTITIES)
            .build();
        QueryResults<Entity> results = datastore.run(query);
        ObjectNode report = buildHostReportFromEntities(hostOrHash, hash, now, () -> results);
        if (reportCache.size() > 256) {
            reportCache.entrySet().removeIf(e -> now >= e.getValue().expiresAtMs());
        }
        reportCache.put(hash, new CachedReport(report, now + REPORT_CACHE_TTL_MS));
        return report;
    }

    static ObjectNode buildHostReportFromEntities(
        String hostOrHash,
        String hash,
        long now,
        Iterable<Entity> entities
    ) {
        long currentHourStartMs = (now / ONE_HOUR_MS) * ONE_HOUR_MS;
        long windowStartMs = currentHourStartMs - (WINDOW_HOURS - 1L) * ONE_HOUR_MS;

        int totalMatches = 0;
        int completed = 0;
        int inProgress = 0;
        int aborted = 0;
        int abandoned = 0;
        int scrambled = 0;
        long latestStartTime = 0;
        double playerHoursMs = 0;
        Set<String> games = new HashSet<>();
        Set<String> players = new HashSet<>();
        int[] hourlyCompleted = new int[WINDOW_HOURS];
        int[] hourlyInProgress = new int[WINDOW_HOURS];
        int[] hourlyAbandoned = new int[WINDOW_HOURS];
        int[] hourlyAborted = new int[WINDOW_HOURS];

        for (Entity e : entities) {
            totalMatches++;
            boolean isCompleted = DatastoreClients.getBooleanOrDefault(e, "isCompleted", false);
            boolean isAborted = DatastoreClients.getBooleanOrDefault(e, "isAborted", false);
            boolean isScrambled = DatastoreClients.getBooleanOrDefault(e, "scrambled", false);
            long startTime = DatastoreClients.getLongOrDefault(e, "startTime", 0);
            long matchLength = DatastoreClients.getLongOrDefault(e, "matchLength", 0);
            long lastUpdatedMs = DatastoreClients.getInstant(e, "lastUpdated")
                .map(Instant::toEpochMilli)
                .orElse(0L);
            latestStartTime = Math.max(latestStartTime, startTime);

            int bucketIdx = (int) ((startTime - windowStartMs) / ONE_HOUR_MS);
            if (bucketIdx < 0) {
                bucketIdx = 0;
            } else if (bucketIdx >= WINDOW_HOURS) {
                bucketIdx = WINDOW_HOURS - 1;
            }

            if (isAborted) {
                aborted++;
                hourlyAborted[bucketIdx]++;
            } else if (isCompleted) {
                completed++;
                hourlyCompleted[bucketIdx]++;
            } else {
                long lastActivityMs;
                if (matchLength > 0) {
                    lastActivityMs = startTime + matchLength;
                } else if (lastUpdatedMs >= startTime) {
                    lastActivityMs = lastUpdatedMs;
                } else {
                    lastActivityMs = startTime;
                }
                if (now - lastActivityMs >= TWO_HOURS_MS) {
                    abandoned++;
                    hourlyAbandoned[bucketIdx]++;
                } else {
                    inProgress++;
                    hourlyInProgress[bucketIdx]++;
                }
            }

            if (isScrambled) scrambled++;
            DatastoreClients.getString(e, "gameMetaURL").ifPresent(games::add);
            List<String> names = DatastoreClients.getStringList(e, "playerNamesFromHost");
            int realPlayers = 0;
            for (String name : names) {
                if (!name.isBlank()) {
                    players.add(name);
                    if (!name.equalsIgnoreCase("random")) realPlayers++;
                }
            }
            playerHoursMs += matchLength * realPlayers;
        }

        ObjectNode report = MAPPER.createObjectNode();
        report.put("host", hostOrHash);
        report.put("hashedMatchHostPK", hash);
        report.put("generatedAt", now);
        report.put("windowDays", 7);
        report.put("totalMatches", totalMatches);
        report.put("completedMatches", completed);
        report.put("inProgressMatches", inProgress);
        report.put("abortedMatches", aborted);
        report.put("abandonedMatches", abandoned);
        report.put("scrambledMatches", scrambled);
        report.put("latestStartTime", latestStartTime);
        report.put("uniqueGames", games.size());
        report.put("uniquePlayers", players.size());
        report.put("playerHours", Math.round((playerHoursMs / 3_600_000.0) * 100.0) / 100.0);

        ArrayNode hourly = report.putArray("hourlyBuckets");
        for (int i = 0; i < WINDOW_HOURS; i++) {
            ObjectNode bucket = hourly.addObject();
            bucket.put("hourStartMs", windowStartMs + i * ONE_HOUR_MS);
            bucket.put("completed", hourlyCompleted[i]);
            bucket.put("inProgress", hourlyInProgress[i]);
            bucket.put("abandoned", hourlyAbandoned[i]);
            bucket.put("aborted", hourlyAborted[i]);
        }
        return report;
    }
}
