package io.orchestrator.controller;

import io.orchestrator.config.NodeConfig;
import io.orchestrator.config.OrchestratorConfig;
import io.orchestrator.event.EventBus;
import io.orchestrator.event.InMemoryEventBus;
import io.orchestrator.node.Node;
import io.orchestrator.storage.InMemoryKeyValueStore;
import io.orchestrator.storage.KeyValueStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class WorkflowControllerTest {

    private OrchestratorConfig config;
    private EventBus eventBus;
    private KeyValueStore keyValueStore;
    private WorkflowController controller;

    @BeforeEach
    void setUp() {
        config = OrchestratorConfig.defaultConfig();
        eventBus = new InMemoryEventBus();
        keyValueStore = new InMemoryKeyValueStore();
        controller = new WorkflowController(config, eventBus, keyValueStore);
    }

    @Test
    void testRegisterNodeType() {
        Node mockNode = mock(Node.class);
        when(mockNode.getType()).thenReturn("test-node");

        controller.registerNodeType("test-node", () -> mockNode);

        // Verify registration (indirectly by checking it doesn't throw)
        assertThatNoException().isThrownBy(() ->
            controller.registerNodeType("another-node", () -> mockNode)
        );
    }

    @Test
    void testStartAndStop() throws Exception {
        controller.start();

        // Give it a moment to start
        Thread.sleep(100);

        // Verify controller started
        assertThatNoException().isThrownBy(() -> controller.close());
    }

    @Test
    void testSpawnNode() {
        Node mockNode = mock(Node.class);
        when(mockNode.getType()).thenReturn("test");
        when(mockNode.getSubscriptions()).thenReturn(List.of("test.event"));

        NodeConfig nodeConfig = new NodeConfig(
            "test",
            1,
            5,
            Duration.ofSeconds(300),
            NodeConfig.RetryPolicy.defaultPolicy(),
            Map.of()
        );

        OrchestratorConfig testConfig = new OrchestratorConfig(
            "nats://localhost:4222",
            Duration.ofSeconds(5),
            Duration.ofSeconds(30),
            Map.of("test", nodeConfig)
        );

        WorkflowController testController = new WorkflowController(
            testConfig, eventBus, keyValueStore);

        testController.registerNodeType("test", () -> {
            try {
                Node node = mock(Node.class);
                when(node.getType()).thenReturn("test");
                when(node.getSubscriptions()).thenReturn(List.of("test.event"));
                return node;
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        testController.start();

        // Give time for node spawning
        try {
            Thread.sleep(200);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        testController.close();
    }

    @Test
    void testCloseIsIdempotent() {
        controller.close();
        controller.close(); // Should not throw
        assertThatNoException().isThrownBy(() -> controller.close());
    }
}



