package io.orchestrator.node;

import io.orchestrator.config.NodeConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class RetryPolicyEnhancerTest {

    private RetryPolicyEnhancer enhancer;

    @BeforeEach
    void setUp() {
        enhancer = new RetryPolicyEnhancer();
    }

    @Test
    void testGetDefaultPolicy() {
        RetryPolicy policy = enhancer.getRetryPolicy("unknown-type", "task-1");

        assertThat(policy).isNotNull();
        assertThat(policy.getMaxAttempts()).isEqualTo(3);
    }

    @Test
    void testRegisterNodeTypePolicy() {
        NodeConfig.RetryPolicy retryConfig = new NodeConfig.RetryPolicy(
            5,
            NodeConfig.RetryPolicy.BackoffType.EXPONENTIAL,
            Duration.ofSeconds(2),
            Duration.ofSeconds(120),
            2.0,
            false
        );

        RetryPolicy policy = new RetryPolicy(retryConfig);
        enhancer.registerNodeTypePolicy("build", policy);

        RetryPolicy retrieved = enhancer.getRetryPolicy("build", "task-1");
        assertThat(retrieved.getMaxAttempts()).isEqualTo(5);
    }

    @Test
    void testTaskOverride() {
        // Register node type policy
        NodeConfig.RetryPolicy nodeConfig = new NodeConfig.RetryPolicy(
            3,
            NodeConfig.RetryPolicy.BackoffType.EXPONENTIAL,
            Duration.ofSeconds(1),
            Duration.ofSeconds(60),
            2.0,
            false
        );
        RetryPolicy nodePolicy = new RetryPolicy(nodeConfig);
        enhancer.registerNodeTypePolicy("build", nodePolicy);

        // Set task override
        NodeConfig.RetryPolicy taskConfig = new NodeConfig.RetryPolicy(
            10,
            NodeConfig.RetryPolicy.BackoffType.FIXED,
            Duration.ofSeconds(5),
            Duration.ofSeconds(60),
            1.0,
            false
        );
        RetryPolicy taskPolicy = new RetryPolicy(taskConfig);
        enhancer.setTaskOverride("task-1", taskPolicy);

        // Task override should be used
        RetryPolicy retrieved = enhancer.getRetryPolicy("build", "task-1");
        assertThat(retrieved.getMaxAttempts()).isEqualTo(10);

        // Other tasks should use node policy
        RetryPolicy otherTask = enhancer.getRetryPolicy("build", "task-2");
        assertThat(otherTask.getMaxAttempts()).isEqualTo(3);
    }

    @Test
    void testClearTaskOverride() {
        NodeConfig.RetryPolicy taskConfig = new NodeConfig.RetryPolicy(
            10,
            NodeConfig.RetryPolicy.BackoffType.FIXED,
            Duration.ofSeconds(5),
            Duration.ofSeconds(60),
            1.0,
            false
        );
        RetryPolicy taskPolicy = new RetryPolicy(taskConfig);
        enhancer.setTaskOverride("task-1", taskPolicy);

        enhancer.clearTaskOverride("task-1");

        // Should fall back to default
        RetryPolicy retrieved = enhancer.getRetryPolicy("unknown", "task-1");
        assertThat(retrieved).isNotNull();
    }
}



