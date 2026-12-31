package org.ggp.database;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.cloud.datastore.Cursor;
import com.google.cloud.datastore.Datastore;
import com.google.cloud.datastore.Entity;
import com.google.cloud.datastore.EntityQuery;
import com.google.cloud.datastore.NullValue;
import com.google.cloud.datastore.Query;
import com.google.cloud.datastore.QueryResults;
import com.google.cloud.datastore.StructuredQuery.CompositeFilter;
import com.google.cloud.datastore.StructuredQuery.Filter;
import com.google.cloud.datastore.StructuredQuery.OrderBy;
import com.google.cloud.datastore.StructuredQuery.PropertyFilter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;
import org.ggp.cloud.datastore.DatastoreClients;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Parameterized Cloud Datastore query engine replacing legacy string-interpolated JDOQL
 * in {@code ggp.database.queries.MatchQuery} (eliminating injection vulnerabilities).
 */
public final class MatchQueryService {
    private static final Logger LOG = LoggerFactory.getLogger(MatchQueryService.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Pattern SAFE_GAME_KEY = Pattern.compile("^[A-Za-z0-9_.-]{2,64}$");
    private static final long SIX_HOURS_MS = 21_600_000L;
    private static final long BULK_CACHE_TTL_MS = 60_000L;
    private static final int BULK_CACHE_MAX_ENTRIES = 64;
    private static final long SEARCH_CACHE_TTL_MS = 30_000L;
    private static final int SEARCH_CACHE_MAX_ENTRIES = 256;

    private record CacheEntry(ObjectNode value, long expiresAtMs) {}

    private final Datastore datastore;
    private final Map<String, CacheEntry> bulkCache = java.util.Collections.synchronizedMap(
        new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, CacheEntry> eldest) {
                return size() > BULK_CACHE_MAX_ENTRIES;
            }
        }
    );
    private final Map<String, CacheEntry> searchCache = java.util.Collections.synchronizedMap(
        new LinkedHashMap<>(32, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, CacheEntry> eldest) {
                return size() > SEARCH_CACHE_MAX_ENTRIES;
            }
        }
    );

    public MatchQueryService(Datastore datastore) {
        this.datastore = datastore;
    }

    public Optional<ObjectNode> execute(String rpc) {
        if (rpc == null || rpc.isBlank()) {
            return Optional.empty();
        }
        if (rpc.startsWith("filterLog,")) {
            return Optional.ofNullable(runLogQuery(rpc));
        }
        if (rpc.equals("export1000") || rpc.startsWith("export1000,")) {
            return Optional.ofNullable(getCachedOrLoad(bulkCache, "export1000", BULK_CACHE_TTL_MS, this::runExportQuery));
        }
        if (rpc.startsWith("filter")) {
            if (datastore != null && isCacheableRecent1000(rpc)) {
                return Optional.ofNullable(getCachedOrLoad(bulkCache, rpc, BULK_CACHE_TTL_MS, () -> runMatchFilterQuery(rpc)));
            }
            return Optional.ofNullable(runMatchFilterQuery(rpc));
        }
        return Optional.empty();
    }

    private static boolean isCacheableRecent1000(String rpc) {
        if (!rpc.contains(",recent1000,")) {
            return false;
        }
        String[] parts = rpc.split(",", -1);
        if (parts.length < 3) {
            return false;
        }
        String verb = parts[0];
        if ("filter".equals(verb) || "filterActive".equals(verb) || "filterActiveSet".equals(verb)) {
            return parts.length < 4 || parts[3].isBlank();
        }
        return parts.length < 5 || parts[4].isBlank();
    }

    private static ObjectNode getCachedOrLoad(
        Map<String, CacheEntry> cache,
        String key,
        long ttlMs,
        java.util.function.Supplier<ObjectNode> loader
    ) {
        long now = System.currentTimeMillis();
        CacheEntry hit = cache.get(key);
        if (hit != null && hit.expiresAtMs() > now) {
            return hit.value().deepCopy();
        }
        ObjectNode loaded = loader.get();
        if (loaded != null) {
            cache.put(key, new CacheEntry(loaded.deepCopy(), now + ttlMs));
        }
        return loaded;
    }

    private ObjectNode runMatchFilterQuery(String rpc) {
        Deque<String> params = new ArrayDeque<>(Arrays.asList(rpc.split(",", -1)));
        if (params.size() < 3) {
            return null;
        }
        String verb = params.pop();
        String domain = params.pop();
        String host = params.pop();
        if (verb.isEmpty() || domain.isEmpty() || host.isEmpty()) {
            return null;
        }

        List<Filter> filters = new ArrayList<>();
        String gameMetaParam = null;
        switch (verb) {
            case "filter" -> {}
            case "filterPlayer" -> {
                if (params.isEmpty() || params.peek().isEmpty()) return null;
                filters.add(PropertyFilter.eq("playerNamesFromHost", params.pop()));
            }
            case "filterGame" -> {
                if (params.isEmpty() || params.peek().isEmpty()) return null;
                gameMetaParam = params.pop();
            }
            case "filterTournament" -> {
                if (params.isEmpty() || params.peek().isEmpty()) return null;
                filters.add(PropertyFilter.eq("tournamentNameFromHost", params.pop()));
            }
            case "filterActive", "filterActiveSet" -> {
                long sixHoursAgo = System.currentTimeMillis() - SIX_HOURS_MS;
                filters.add(PropertyFilter.eq("isCompleted", false));
                filters.add(PropertyFilter.eq("isAborted", false));
                filters.add(PropertyFilter.gt("startTime", sixHoursAgo));
            }
            default -> {
                return null;
            }
        }

        if ("unsigned".equals(host)) {
            filters.add(PropertyFilter.eq("hashedMatchHostPK", new NullValue()));
        } else if (!"all".equals(host)) {
            filters.add(PropertyFilter.eq("hashedMatchHostPK", host));
        }

        int limit = switch (domain) {
            case "recent" -> 50;
            case "recent1000" -> 1000;
            default -> -1;
        };
        if (limit < 0) {
            return null;
        }

        ObjectNode response = MAPPER.createObjectNode();
        ArrayNode matches = response.putArray("queryMatches");
        if (datastore == null) {
            response.put("queryCursor", "");
            return response;
        }

        String cursorStr = (!params.isEmpty() && !params.peek().isBlank()) ? params.pop() : null;
        if (gameMetaParam != null) {
            List<String> gameUrls = gameMetaSchemeVariants(gameMetaParam);
            if (gameUrls.size() > 1 && cursorStr == null) {
                Map<String, Entity> merged = new LinkedHashMap<>();
                for (String url : gameUrls) {
                    List<Filter> variantFilters = new ArrayList<>(filters);
                    variantFilters.add(PropertyFilter.eq("gameMetaURL", url));
                    EntityQuery.Builder qb = Query.newEntityQueryBuilder()
                        .setKind(CondensedMatchCodec.KIND)
                        .setOrderBy(OrderBy.desc("startTime"))
                        .setLimit(limit);
                    if (variantFilters.size() == 1) {
                        qb.setFilter(variantFilters.get(0));
                    } else {
                        qb.setFilter(CompositeFilter.and(
                            variantFilters.get(0),
                            variantFilters.subList(1, variantFilters.size()).toArray(Filter[]::new)
                        ));
                    }
                    collectEntities(qb.build(), merged);
                }
                List<Entity> sorted = new ArrayList<>(merged.values());
                sorted.sort(Comparator.comparingLong(
                    (Entity e) -> DatastoreClients.getLong(e, "startTime").orElse(0L)
                ).reversed());
                int outCount = Math.min(limit, sorted.size());
                for (int i = 0; i < outCount; i++) {
                    matches.add(CondensedMatchCodec.toJson(sorted.get(i)));
                }
                response.put("queryCursor", "");
                return response;
            }
            filters.add(PropertyFilter.eq("gameMetaURL", gameMetaParam));
        }

        EntityQuery.Builder qb = Query.newEntityQueryBuilder()
            .setKind(CondensedMatchCodec.KIND)
            .setOrderBy(OrderBy.desc("startTime"))
            .setLimit(limit);
        if (filters.size() == 1) {
            qb.setFilter(filters.get(0));
        } else if (filters.size() > 1) {
            qb.setFilter(CompositeFilter.and(filters.get(0), filters.subList(1, filters.size()).toArray(Filter[]::new)));
        }
        if (cursorStr != null) {
            try {
                qb.setStartCursor(Cursor.fromUrlSafe(cursorStr));
            } catch (IllegalArgumentException e) {
                return null;
            }
        }

        QueryResults<Entity> results = datastore.run(qb.build());
        int count = 0;
        while (results.hasNext()) {
            Entity entity = results.next();
            count++;
            if ("filterActiveSet".equals(verb)) {
                matches.add(entity.getKey().hasName()
                    ? entity.getKey().getName()
                    : DatastoreClients.getStringOrDefault(entity, "matchURL", ""));
            } else {
                matches.add(CondensedMatchCodec.toJson(entity));
            }
        }
        String nextCursor = "";
        if (count >= 50 && results.getCursorAfter() != null) {
            nextCursor = results.getCursorAfter().toUrlSafe();
        }
        response.put("queryCursor", nextCursor);
        return response;
    }

    static List<String> gameMetaSchemeVariants(String rawUrl) {
        if (rawUrl == null) {
            return List.of();
        }
        if (rawUrl.startsWith("http://games.ggp.org/")) {
            return List.of(rawUrl, "https://" + rawUrl.substring("http://".length()));
        }
        if (rawUrl.startsWith("https://games.ggp.org/")) {
            return List.of(rawUrl, "http://" + rawUrl.substring("https://".length()));
        }
        return List.of(rawUrl);
    }

    private ObjectNode runLogQuery(String rpc) {
        String matchUrl = rpc.substring("filterLog,".length());
        if (matchUrl.isBlank()) {
            return null;
        }
        ObjectNode response = MAPPER.createObjectNode();
        ArrayNode logs = response.putArray("playerLogs");
        if (datastore == null) {
            return response;
        }
        Query<Entity> query = Query.newEntityQueryBuilder()
            .setKind("MatchLog")
            .setFilter(PropertyFilter.eq("matchURL", matchUrl))
            .build();
        QueryResults<Entity> results = datastore.run(query);
        while (results.hasNext()) {
            DatastoreClients.getString(results.next(), "playerName").ifPresent(logs::add);
        }
        return response;
    }

    private ObjectNode runExportQuery() {
        ObjectNode response = MAPPER.createObjectNode();
        ArrayNode matches = response.putArray("matches");
        if (datastore == null) {
            return response;
        }
        Query<Entity> query = Query.newEntityQueryBuilder()
            .setKind(CondensedMatchCodec.KIND)
            .setOrderBy(OrderBy.desc("startTime"))
            .setLimit(1000)
            .build();
        QueryResults<Entity> results = datastore.run(query);
        while (results.hasNext()) {
            matches.add(CondensedMatchCodec.toJson(results.next()));
        }
        return response;
    }

    public ObjectNode searchMatches(String rawQuery, int requestedLimit) {
        String q = rawQuery == null ? "" : rawQuery.trim();
        int limit = Math.max(1, Math.min(20, requestedLimit));
        if (q.length() < 2 || datastore == null) {
            ObjectNode response = MAPPER.createObjectNode();
            response.put("query", q);
            response.putArray("matches");
            return response;
        }
        String cacheKey = q + "|" + limit;
        return getCachedOrLoad(searchCache, cacheKey, SEARCH_CACHE_TTL_MS, () -> computeSearchMatches(q, limit));
    }

    private ObjectNode computeSearchMatches(String q, int limit) {
        ObjectNode response = MAPPER.createObjectNode();
        response.put("query", q);
        ArrayNode matches = response.putArray("matches");

        Map<String, Entity> found = new LinkedHashMap<>();
        int scanLimit = Math.min(40, limit * 3);

        // 1. matchId prefix range
        runSafeSearch("matchId-prefix", () -> {
            Query<Entity> query = Query.newEntityQueryBuilder()
                .setKind(CondensedMatchCodec.KIND)
                .setFilter(CompositeFilter.and(
                    PropertyFilter.ge("matchId", q),
                    PropertyFilter.lt("matchId", q + "\uffff")
                ))
                .setLimit(scanLimit)
                .build();
            collectEntities(query, found);
        });

        // 2. Exact playerNamesFromHost ordered by startTime desc
        runSafeSearch("player-exact", () -> {
            Query<Entity> query = Query.newEntityQueryBuilder()
                .setKind(CondensedMatchCodec.KIND)
                .setFilter(PropertyFilter.eq("playerNamesFromHost", q))
                .setOrderBy(OrderBy.desc("startTime"))
                .setLimit(limit)
                .build();
            collectEntities(query, found);
        });

        // 2b. Player prefix range fallback when fewer than limit hits
        if (found.size() < limit) {
            runSafeSearch("player-prefix", () -> {
                Query<Entity> query = Query.newEntityQueryBuilder()
                    .setKind(CondensedMatchCodec.KIND)
                    .setFilter(CompositeFilter.and(
                        PropertyFilter.ge("playerNamesFromHost", q),
                        PropertyFilter.lt("playerNamesFromHost", q + "\uffff")
                    ))
                    .setLimit(scanLimit)
                    .build();
                collectEntities(query, found);
            });
        }

        // 3. gameMetaURL lookup
        if (q.startsWith("http://") || q.startsWith("https://")) {
            runSafeSearch("game-url", () -> {
                Query<Entity> query = Query.newEntityQueryBuilder()
                    .setKind(CondensedMatchCodec.KIND)
                    .setFilter(PropertyFilter.eq("gameMetaURL", q))
                    .setOrderBy(OrderBy.desc("startTime"))
                    .setLimit(limit)
                    .build();
                collectEntities(query, found);
            });
        } else if (SAFE_GAME_KEY.matcher(q).matches()) {
            List<String> candidateUrls = buildCandidateGameUrls(q);
            for (String metaUrl : candidateUrls) {
                runSafeSearch("game-key:" + metaUrl, () -> {
                    Query<Entity> query = Query.newEntityQueryBuilder()
                        .setKind(CondensedMatchCodec.KIND)
                        .setFilter(PropertyFilter.eq("gameMetaURL", metaUrl))
                        .setOrderBy(OrderBy.desc("startTime"))
                        .setLimit(6)
                        .build();
                    collectEntities(query, found);
                });
            }
        }

        List<Entity> sorted = new ArrayList<>(found.values());
        sorted.sort(Comparator.comparingLong(
            (Entity e) -> DatastoreClients.getLong(e, "startTime").orElse(0L)
        ).reversed());

        int count = Math.min(limit, sorted.size());
        for (int i = 0; i < count; i++) {
            matches.add(CondensedMatchCodec.toJson(sorted.get(i)));
        }
        return response;
    }

    static List<String> buildCandidateGameUrls(String gameKey) {
        return List.of(
            "https://games.ggp.org/base/games/" + gameKey + "/v0/",
            "https://games.ggp.org/base/games/" + gameKey + "/v1/",
            "http://games.ggp.org/base/games/" + gameKey + "/v0/",
            "http://games.ggp.org/base/games/" + gameKey + "/v1/",
            "https://games.ggp.org/dresden/games/" + gameKey + "/v0/",
            "http://games.ggp.org/dresden/games/" + gameKey + "/v0/"
        );
    }

    private void collectEntities(Query<Entity> query, Map<String, Entity> found) {
        QueryResults<Entity> results = datastore.run(query);
        while (results.hasNext()) {
            Entity entity = results.next();
            String key = entity.getKey().hasName()
                ? entity.getKey().getName()
                : DatastoreClients.getStringOrDefault(entity, "matchURL", "");
            if (!key.isEmpty()) {
                found.putIfAbsent(key, entity);
            }
        }
    }

    private void runSafeSearch(String label, Runnable queryTask) {
        try {
            queryTask.run();
        } catch (RuntimeException e) {
            LOG.warn("Match search sub-query '{}' skipped: {}", label, e.getMessage());
        }
    }
}
