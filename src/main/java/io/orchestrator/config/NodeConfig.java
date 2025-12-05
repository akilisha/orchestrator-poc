package io.orchestrator.config;

import java.time.Duration;
import java.util.Map;

/**
 * Configuration for a node type.
 */
public record NodeConfig(String type, int minInstances, int maxInstances, Duration idleTimeout, RetryPolicy retryPolicy,
                         Map<String, Object> config) {

    public NodeConfig(String type, int minInstances, int maxInstances,
                      Duration idleTimeout, RetryPolicy retryPolicy,
                      Map<String, Object> config) {
        this.type = type;
        this.minInstances = minInstances;
        this.maxInstances = maxInstances;
        this.idleTimeout = idleTimeout;
        this.retryPolicy = retryPolicy != null ? retryPolicy : RetryPolicy.defaultPolicy();
        this.config = config != null ? Map.copyOf(config) : Map.of();
    }

    @SuppressWarnings("unchecked")
    public <T> T getConfig(String key) {
        return (T) config.get(key);
    }

    /**
         * Retry policy configuration.
         */
        public record RetryPolicy(int maxAttempts, BackoffType backoffType, Duration initialDelay, Duration maxDelay,
                                  double multiplier, boolean jitter) {

        public static RetryPolicy defaultPolicy() {
                return new RetryPolicy(3, BackoffType.EXPONENTIAL,
                        Duration.ofSeconds(1), Duration.ofSeconds(60),
                        2.0, true);
            }

            public long initialDelayMs() {
                return initialDelay.toMillis();
            }

            public long maxDelayMs() {
                return maxDelay.toMillis();
            }

            public enum BackoffType {
                EXPONENTIAL,
                LINEAR,
                FIXED,
                NONE
            }
        }
}

