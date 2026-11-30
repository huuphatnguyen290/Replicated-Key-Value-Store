package io.quorumkv.client;

import java.nio.file.Path;
import java.time.Duration;

public record ClientOptions(Duration timeout, Duration attemptTimeout, int maxAttempts, int maxInFlight,
                            String token, boolean tls, Path ca, Path certificate, Path privateKey) {
    public ClientOptions {
        if (timeout.isZero() || timeout.isNegative() || attemptTimeout.isZero() || attemptTimeout.isNegative()
                || maxAttempts < 1 || maxInFlight < 1 || token == null) {
            throw new IllegalArgumentException("Invalid client deadlines, attempts, or capacity");
        }
        if ((certificate == null) != (privateKey == null)
                || (!tls && (ca != null || certificate != null))) {
            throw new IllegalArgumentException("Invalid client TLS configuration");
        }
    }

    public static ClientOptions defaults() {
        return new ClientOptions(Duration.ofSeconds(5), Duration.ofMillis(800), 12, 1024,
                System.getenv().getOrDefault("QKV_CLIENT_TOKEN", ""), false, null, null, null);
    }

    public ClientOptions withMaxInFlight(int limit) {
        return new ClientOptions(timeout, attemptTimeout, maxAttempts, limit, token,
                tls, ca, certificate, privateKey);
    }
}
