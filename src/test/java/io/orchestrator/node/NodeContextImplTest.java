package io.orchestrator.node;

import io.orchestrator.config.NodeConfig;
import io.orchestrator.event.EventBus;
import io.orchestrator.storage.InMemoryKeyValueStore;
import io.orchestrator.storage.KeyValueStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class NodeContextImplTest {

    @Mock
    private EventBus eventBus;

    private KeyValueStore keyValueStore;
    private NodeConfig nodeConfig;
    private NodeContextImpl context;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        keyValueStore = new InMemoryKeyValueStore();

        NodeConfig.RetryPolicy retryPolicy = new NodeConfig.RetryPolicy(
            3,
            NodeConfig.RetryPolicy.BackoffType.EXPONENTIAL,
            Duration.ofSeconds(1),
            Duration.ofSeconds(60),
            2.0,
            true
        );

        nodeConfig = new NodeConfig(
            "build",
            1,
            5,
            Duration.ofSeconds(300),
            retryPolicy,
            java.util.Map.of()
        );

        context = new NodeContextImpl("node-1", eventBus, keyValueStore, nodeConfig);
    }

    @Test
    void testGetNodeId() {
        assertThat(context.getNodeId()).isEqualTo("node-1");
    }

    @Test
    void testGetEventBus() {
        assertThat(context.getEventBus()).isSameAs(eventBus);
    }

    @Test
    void testGetKeyValueStore() {
        assertThat(context.getKeyValueStore()).isSameAs(keyValueStore);
    }

    @Test
    void testGetConfig() {
        assertThat(context.getConfig()).isSameAs(nodeConfig);
    }

    @Test
    void testShutdownRequested() {
        assertThat(context.isShutdownRequested()).isFalse();

        context.requestShutdown();

        assertThat(context.isShutdownRequested()).isTrue();
    }

    @Test
    void testHeartbeat() {
        context.heartbeat();

        Optional<Instant> heartbeat = keyValueStore.get("nodes/node-1/heartbeat", Instant.class);
        assertThat(heartbeat).isPresent();
    }

    @Test
    void testArtifactOperations() {
        Artifact artifact = Artifact.builder()
            .id("artifact-1")
            .type("jar")
            .location("s3://bucket/artifact.jar")
            .putMetadata("size", 1024)
            .build();

        context.putArtifact(artifact);

        Optional<Artifact> retrieved = context.getArtifact("artifact-1");
        assertThat(retrieved).isPresent();
        assertThat(retrieved.get().id()).isEqualTo("artifact-1");
        assertThat(retrieved.get().location()).isEqualTo("s3://bucket/artifact.jar");
    }

    @Test
    void testClaimTask() {
        Task task = Task.builder()
            .id("task-1")
            .workflowId("workflow-1")
            .type("build")
            .status(TaskStatus.READY)
            .build();

        keyValueStore.put("tasks/task-1", task);

        Optional<Task> claimed = context.claimTask("task-1");

        assertThat(claimed).isPresent();
        assertThat(claimed.get().getStatus()).isEqualTo(TaskStatus.RUNNING);
        assertThat(claimed.get().getAssignedTo()).isEqualTo("node-1");
    }

    @Test
    void testClaimTaskAlreadyClaimed() {
        Task task = Task.builder()
            .id("task-1")
            .workflowId("workflow-1")
            .type("build")
            .status(TaskStatus.RUNNING)
            .assignedTo("node-2")
            .build();

        keyValueStore.put("tasks/task-1", task);

        Optional<Task> claimed = context.claimTask("task-1");

        assertThat(claimed).isEmpty();
    }

    @Test
    void testUpdateTaskStatus() {
        Task task = Task.builder()
            .id("task-1")
            .workflowId("workflow-1")
            .type("build")
            .status(TaskStatus.RUNNING)
            .assignedTo("node-1")
            .build();

        keyValueStore.put("tasks/task-1", task);

        TaskResult result = TaskResult.ofSuccess();
        context.updateTaskStatus("task-1", TaskStatus.COMPLETED, result);

        Optional<Task> updated = keyValueStore.get("tasks/task-1", Task.class);
        assertThat(updated).isPresent();
        assertThat(updated.get().getStatus()).isEqualTo(TaskStatus.COMPLETED);
        assertThat(updated.get().getCompletedAt()).isNotNull();
    }

    @Test
    void testCheckpointOperations() {
        Checkpoint checkpoint = Checkpoint.builder()
            .taskId("task-1")
            .progressPercentage(50.0)
            .putState("step", "processing")
            .build();

        context.checkpoint("task-1", checkpoint);

        Optional<Checkpoint> retrieved = context.getCheckpoint("task-1");
        assertThat(retrieved).isPresent();
        assertThat(retrieved.get().getProgressPercentage()).isEqualTo(50.0);
    }
}


