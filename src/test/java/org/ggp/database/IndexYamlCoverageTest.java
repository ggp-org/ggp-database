package org.ggp.database;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class IndexYamlCoverageTest {
    private record IndexDef(String kind, List<String> props) {}

    private static List<IndexDef> parseIndexes(Path path) throws Exception {
        List<IndexDef> defs = new ArrayList<>();
        String currentKind = null;
        List<String> currentProps = null;
        String pendingName = null;
        for (String raw : Files.readAllLines(path)) {
            String line = raw.strip();
            if (line.isEmpty() || line.startsWith("#") || line.equals("indexes:") || line.equals("properties:")) {
                continue;
            }
            if (line.startsWith("- kind:")) {
                if (currentKind != null && currentProps != null) {
                    if (pendingName != null) {
                        currentProps.add(pendingName + ":asc");
                        pendingName = null;
                    }
                    defs.add(new IndexDef(currentKind, currentProps));
                }
                currentKind = line.substring("- kind:".length()).trim();
                currentProps = new ArrayList<>();
            } else if (line.startsWith("- name:")) {
                if (pendingName != null && currentProps != null) {
                    currentProps.add(pendingName + ":asc");
                }
                pendingName = line.substring("- name:".length()).trim();
            } else if (line.startsWith("direction:") && pendingName != null && currentProps != null) {
                currentProps.add(pendingName + ":" + line.substring("direction:".length()).trim());
                pendingName = null;
            }
        }
        if (currentKind != null && currentProps != null) {
            if (pendingName != null) {
                currentProps.add(pendingName + ":asc");
            }
            defs.add(new IndexDef(currentKind, currentProps));
        }
        return defs;
    }

    @Test
    void indexYamlCoversAllRequiredCompositeQueries() throws Exception {
        List<IndexDef> defs = parseIndexes(Path.of("index.yaml"));
        List<List<String>> required = List.of(
            List.of("hashedMatchHostPK:asc", "startTime:asc"),
            List.of("hashedMatchHostPK:asc", "startTime:desc"),
            List.of("hashedMatchHostPK:asc", "playerNamesFromHost:asc", "startTime:desc"),
            List.of("hashedMatchHostPK:asc", "gameMetaURL:asc", "startTime:desc"),
            List.of("hashedMatchHostPK:asc", "tournamentNameFromHost:asc", "startTime:desc"),
            List.of("hashedMatchHostPK:asc", "isCompleted:asc", "startTime:desc"),
            List.of("hashedMatchHostPK:asc", "isCompleted:asc", "isAborted:asc", "startTime:desc"),
            List.of("gameMetaURL:asc", "startTime:desc"),
            List.of("isCompleted:asc", "isAborted:asc", "startTime:desc"),
            List.of("playerNamesFromHost:asc", "startTime:desc")
        );
        for (List<String> req : required) {
            boolean found = defs.stream().anyMatch(d -> d.kind().equals("CondensedMatch") && d.props().equals(req));
            assertTrue(found, "Missing required CondensedMatch composite index: " + req);
        }
    }
}
