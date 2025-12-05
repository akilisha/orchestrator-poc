package io.orchestrator.node;

import io.orchestrator.config.NodeConfig;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class RetryPolicyTest {

    @Test
    void testExponentialBackoff() {
        NodeConfig.RetryPolicy retryConfig = new NodeConfig.RetryPolicy(
            3,
            NodeConfig.RetryPolicy.BackoffType.EXPONENTIAL,
            Duration.ofSeconds(1),
            Duration.ofSeconds(60),
            2.0,
            false // no jitter for predictable testing
        );

        RetryPolicy policy = new RetryPolicy(retryConfig);

        // Attempt 1: 1s * 2^0 = 1s
        assertThat(policy.calculateDelay(1)).isEqualTo(1000);

        // Attempt 2: 1s * 2^1 = 2s
        assertThat(policy.calculateDelay(2)).isEqualTo(2000);

        // Attempt 3: 1s * 2^2 = 4s
        assertThat(policy.calculateDelay(3)).isEqualTo(4000);
    }

    @Test
    void testLinearBackoff() {
        NodeConfig.RetryPolicy retryConfig = new NodeConfig.RetryPolicy(
            3,
            NodeConfig.RetryPolicy.BackoffType.LINEAR,
            Duration.ofSeconds(2),
            Duration.ofSeconds(60),
            1.0,
            false
        );

        RetryPolicy policy = new RetryPolicy(retryConfig);

        // Attempt 1: 2s * 1 = 2s
        assertThat(policy.calculateDelay(1)).isEqualTo(2000);

        // Attempt 2: 2s * 2 = 4s
        assertThat(policy.calculateDelay(2)).isEqualTo(4000);

        // Attempt 3: 2s * 3 = 6s
        assertThat(policy.calculateDelay(3)).isEqualTo(6000);
    }

    @Test
    void testFixedBackoff() {
        NodeConfig.RetryPolicy retryConfig = new NodeConfig.RetryPolicy(
            3,
            NodeConfig.RetryPolicy.BackoffType.FIXED,
            Duration.ofSeconds(5),
            Duration.ofSeconds(60),
            1.0,
            false
        );

        RetryPolicy policy = new RetryPolicy(retryConfig);

        // All attempts should have same delay
        assertThat(policy.calculateDelay(1)).isEqualTo(5000);
        assertThat(policy.calculateDelay(2)).isEqualTo(5000);
        assertThat(policy.calculateDelay(3)).isEqualTo(5000);
    }

    @Test
    void testMaxDelayCap() {
        NodeConfig.RetryPolicy retryConfig = new NodeConfig.RetryPolicy(
            5,
            NodeConfig.RetryPolicy.BackoffType.EXPONENTIAL,
            Duration.ofSeconds(10),
            Duration.ofSeconds(30), // max delay
            2.0,
            false
        );

        RetryPolicy policy = new RetryPolicy(retryConfig);

        // Attempt 1: 10s (within limit)
        assertThat(policy.calculateDelay(1)).isEqualTo(10000);

        // Attempt 2: 20s (within limit)
        assertThat(policy.calculateDelay(2)).isEqualTo(20000);

        // Attempt 3: 40s (capped at 30s)
        assertThat(policy.calculateDelay(3)).isEqualTo(30000);
    }

    @Test
    void testShouldRetry() {
        NodeConfig.RetryPolicy retryConfig = new NodeConfig.RetryPolicy(
            3,
            NodeConfig.RetryPolicy.BackoffType.EXPONENTIAL,
            Duration.ofSeconds(1),
            Duration.ofSeconds(60),
            2.0,
            false
        );

        RetryPolicy policy = new RetryPolicy(retryConfig);

        assertThat(policy.shouldRetry(1)).isTrue();
        assertThat(policy.shouldRetry(2)).isTrue();
        assertThat(policy.shouldRetry(3)).isFalse(); // max attempts reached
    }

    @Test
    void testJitter() {
        NodeConfig.RetryPolicy retryConfig = new NodeConfig.RetryPolicy(
            3,
            NodeConfig.RetryPolicy.BackoffType.EXPONENTIAL,
            Duration.ofSeconds(10),
            Duration.ofSeconds(60),
            2.0,
            true // jitter enabled
        );

        RetryPolicy policy = new RetryPolicy(retryConfig);

        // With jitter, delay should vary but be close to expected value
        long delay1 = policy.calculateDelay(1);
        long delay2 = policy.calculateDelay(1);

        // Should be within 10% of base (10s) = 9s to 11s range
        assertThat(delay1).isBetween(9000L, 11000L);
        assertThat(delay2).isBetween(9000L, 11000L);
    }
}



