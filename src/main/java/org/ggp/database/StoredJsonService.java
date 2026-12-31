package org.ggp.database;

import com.google.cloud.datastore.Datastore;
import com.google.cloud.datastore.Entity;
import com.google.cloud.datastore.Key;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import org.ggp.cloud.compression.StringCompressor;
import org.ggp.cloud.datastore.DatastoreClients;

/**
 * Reads legacy {@code StoredJSON} subclasses ({@code FinalOverallStats}, {@code FinalPlayerStats},
 * {@code FinalGameStats}, {@code FinalTournamentStats}, {@code IntermediateStatistics}) from
 * Cloud Datastore with automatic overflow retrieval from GCS bucket {@code ggp-database-storedjson}.
 */
public final class StoredJsonService {
    private final Datastore datastore;
    private final Storage storage;
    private final String bucketName;

    public StoredJsonService(Datastore datastore, Storage storage, String bucketName) {
        this.datastore = datastore;
        this.storage = storage;
        this.bucketName = bucketName;
    }

    public Optional<String> getStatsJson(String statsPath) {
        if (statsPath == null || statsPath.isBlank()) {
            return Optional.empty();
        }
        int slash = statsPath.indexOf('/');
        if (slash <= 0 || slash == statsPath.length() - 1) {
            return Optional.empty();
        }
        String label = statsPath.substring(0, slash);
        String tail = statsPath.substring(slash + 1);

        if (tail.equals("overall")) {
            return load("FinalOverallStats", label);
        }
        if (tail.startsWith("players/")) {
            return load("FinalPlayerStats", label + "_player_" + tail.substring("players/".length()));
        }
        if (tail.startsWith("games/")) {
            return load("FinalGameStats", label + "_game_" + tail.substring("games/".length()));
        }
        if (tail.startsWith("tournaments/")) {
            return load("FinalTournamentStats", label + "_tournament_" + tail.substring("tournaments/".length()));
        }
        if (tail.equals("intermediate")) {
            return load("IntermediateStatistics", label);
        }
        return Optional.empty();
    }

    public Optional<String> getMatchLogJson(String logPath) {
        if (logPath == null || logPath.isBlank() || datastore == null) {
            return Optional.empty();
        }
        String[] parts = logPath.split("/", 2);
        if (parts.length != 2 || parts[0].isEmpty() || parts[1].isEmpty()) {
            return Optional.empty();
        }
        String matchId = parts[0];
        String playerName = parts[1];
        // Legacy MatchLog keys used http://matches.ggp.org/matches/<id>/ (plus https and matchbox variants).
        String[] prefixes = {
            "http://matches.ggp.org/matches/",
            "https://matches.ggp.org/matches/",
            "http://matchbox.ggp.org/matches/",
            "https://matchbox.ggp.org/matches/"
        };
        for (String prefix : prefixes) {
            Optional<String> found = load("MatchLog", playerName + "_" + prefix + matchId + "/");
            if (found.isPresent()) {
                return found;
            }
        }
        return Optional.empty();
    }

    private Optional<String> load(String kind, String keyName) {
        if (datastore == null) {
            return Optional.empty();
        }
        Key key = datastore.newKeyFactory().setKind(kind).newKey(keyName);
        Entity entity = datastore.get(key);
        if (entity == null) {
            return Optional.empty();
        }
        Optional<String> inline = DatastoreClients.getString(entity, "theData");
        if (inline.isPresent() && !inline.get().isBlank()) {
            return Optional.of(StringCompressor.decompress(inline.get().trim()));
        }
        if (storage == null || bucketName == null || bucketName.isBlank()) {
            return Optional.empty();
        }
        Blob blob = storage.get(BlobId.of(bucketName, keyName));
        if (blob == null || !blob.exists()) {
            return Optional.empty();
        }
        String compressed = new String(blob.getContent(), StandardCharsets.UTF_8).trim();
        if (compressed.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(StringCompressor.decompress(compressed));
    }
}
