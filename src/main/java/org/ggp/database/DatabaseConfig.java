package org.ggp.database;

import java.util.Arrays;
import java.util.List;

public record DatabaseConfig(
    int port,
    String projectId,
    String storedJsonBucket,
    String oidcAudience,
    List<String> oidcAllowedEmails,
    String tiltyardBaseUrl,
    String matchesBaseUrl
) {
    public static DatabaseConfig fromEnv() {
        int port = parseInt(System.getenv("PORT"), 8080);
        String projectId = envOrDefault("GOOGLE_CLOUD_PROJECT", "ggp-database");
        String bucket = envOrDefault("GGP_STOREDJSON_BUCKET", "ggp-database-storedjson");
        String oidcAud = envOrDefault("GGP_OIDC_AUDIENCE", "");
        String rawEmails = envOrDefault("GGP_OIDC_ALLOWED_EMAILS", "");
        List<String> allowedEmails = rawEmails.isBlank()
            ? List.of()
            : Arrays.stream(rawEmails.split(",")).map(String::trim).filter(s -> !s.isEmpty()).toList();
        String tiltyardUrl = envOrDefault("GGP_TILTYARD_URL", "https://tiltyard.ggp.org").replaceAll("/+$", "");
        String matchesUrl = envOrDefault("GGP_MATCHES_URL", "https://matches.ggp.org").replaceAll("/+$", "");
        return new DatabaseConfig(port, projectId, bucket, oidcAud, allowedEmails, tiltyardUrl, matchesUrl);
    }

    private static String envOrDefault(String name, String fallback) {
        String value = System.getenv(name);
        return (value == null || value.isBlank()) ? fallback : value.trim();
    }

    private static int parseInt(String raw, int fallback) {
        if (raw == null || raw.isBlank()) return fallback;
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }
}
