package io.orchestrator.controller;

import io.orchestrator.event.Event;
import io.orchestrator.event.EventBus;
import io.orchestrator.node.NodeRegistry;
import io.orchestrator.node.Task;
import io.orchestrator.node.TaskStatus;
import io.orchestrator.storage.InMemoryKeyValueStore;
import io.orchestrator.storage.KeyValueStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class OrphanDetectorTest {

    private NodeRegistry nodeRegistry;
    private KeyValueStore keyValueStore;
    private TestEventBus eventBus;
    private OrphanDetector orphanDetector;
    private static final Duration HEARTBEAT_TIMEOUT = Duration.ofSeconds(30);

    @BeforeEach
    void setUp() {
        nodeRegistry = new NodeRegistry();
        keyValueStore = new InMemoryKeyValueStore();
        eventBus = new TestEventBus();
        orphanDetector = new OrphanDetector(nodeRegistry, keyValueStore, eventBus, HEARTBEAT_TIMEOUT);
    }

    @Test
    void testNoOrphans_whenNoTasks() {
        orphanDetector.detectAndRecoverOrphans();

        assertThat(eventBus.publishedEvents).isEmpty();
    }

    @Test
    void testNoOrphans_whenAllTasksReady() {
        // Create tasks in READY state
        createTask("task-1", TaskStatus.READY, null);
        createTask("task-2", TaskStatus.READY, null);

        orphanDetector.detectAndRecoverOrphans();

        assertThat(eventBus.publishedEvents).isEmpty();
    }

    @Test
    void testNoOrphans_whenTasksAssignedToHealthyNodes() {
        // Register healthy nodes
        nodeRegistry.register("node-1", "build");
        nodeRegistry.register("node-2", "build");

        // Create tasks assigned to healthy nodes
        createTask("task-1", TaskStatus.RUNNING, "node-1");
        createTask("task-2", TaskStatus.RUNNING, "node-2");

        orphanDetector.detectAndRecoverOrphans();

        // No orphans should be detected
        assertThat(eventBus.publishedEvents).isEmpty();
    }

    @Test
    void testDetectOrphan_whenNodeNotRegistered() {
        // Create task assigned to non-existent node
        createTask("task-1", TaskStatus.RUNNING, "node-dead");

        orphanDetector.detectAndRecoverOrphans();

        // Should detect orphan and republish event
        assertThat(eventBus.publishedEvents).hasSize(1);
        Event event = eventBus.publishedEvents.get(0);
        assertThat(event.getSubject()).isEqualTo("git.pushed"); // build task
        assertThat(event.getPayload().get("task_id")).isEqualTo("task-1");
        assertThat(event.getPayload().get("recovery")).isEqualTo(true);

        // Task should be reset to READY state
        Task resetTask = keyValueStore.get("tasks/task-1", Task.class).orElseThrow();
        assertThat(resetTask.getStatus()).isEqualTo(TaskStatus.READY);
        assertThat(resetTask.getAssignedTo()).isNull();
    }

    @Test
    void testDetectOrphan_whenNodeHeartbeatStale() throws InterruptedException {
        // Register node and immediately make its heartbeat stale
        nodeRegistry.register("node-stale", "build");

        // Create task assigned to node
        createTask("task-1", TaskStatus.RUNNING, "node-stale");

        // Wait for heartbeat to become stale
        Thread.sleep(HEARTBEAT_TIMEOUT.toMillis() + 100);

        orphanDetector.detectAndRecoverOrphans();

        // Should detect orphan
        assertThat(eventBus.publishedEvents).hasSize(1);
    }

    @Test
    void testDetectOrphan_whenTaskRunningButNoAssignment() {
        // Create task in RUNNING state but not assigned to any node
        // This shouldn't happen in practice, but we handle it
        createTask("task-1", TaskStatus.RUNNING, null);

        orphanDetector.detectAndRecoverOrphans();

        // Should detect orphan
        assertThat(eventBus.publishedEvents).hasSize(1);
    }

    @Test
    void testMultipleOrphans() {
        // Register one healthy node
        nodeRegistry.register("node-healthy", "build");

        // Create mix of tasks
        createTask("task-1", TaskStatus.READY, null); // Not orphan (READY)
        createTask("task-2", TaskStatus.RUNNING, "node-healthy"); // Not orphan (healthy node)
        createTask("task-3", TaskStatus.RUNNING, "node-dead-1"); // Orphan
        createTask("task-4", TaskStatus.RUNNING, "node-dead-2"); // Orphan
        createTask("task-5", TaskStatus.COMPLETED, "node-dead-3"); // Not orphan (COMPLETED)

        orphanDetector.detectAndRecoverOrphans();

        // Should detect 2 orphans
        assertThat(eventBus.publishedEvents).hasSize(2);
    }

    @Test
    void testOrphanRecovery_preservesTaskMetadata() {
        // Create task with metadata
        Task task = Task.builder()
                .id("task-1")
                .workflowId("workflow-1")
                .type("build")
                .status(TaskStatus.RUNNING)
                .assignedTo("node-dead")
                .createdAt(Instant.now().minusSeconds(60))
                .retryCount(1)
                .maxRetries(3)
                .addInputArtifact("artifact-1")
                .build();

        keyValueStore.put("tasks/task-1", task);

        orphanDetector.detectAndRecoverOrphans();

        // Verify task was reset but metadata preserved
        Task resetTask = keyValueStore.get("tasks/task-1", Task.class).orElseThrow();
        assertThat(resetTask.getId()).isEqualTo("task-1");
        assertThat(resetTask.getWorkflowId()).isEqualTo("workflow-1");
        assertThat(resetTask.getType()).isEqualTo("build");
        assertThat(resetTask.getStatus()).isEqualTo(TaskStatus.READY);
        assertThat(resetTask.getAssignedTo()).isNull();
        assertThat(resetTask.getRetryCount()).isEqualTo(1); // Preserved
        assertThat(resetTask.getMaxRetries()).isEqualTo(3);
        assertThat(resetTask.getCreatedAt()).isEqualTo(task.getCreatedAt());
    }

    @Test
    void testListKeysIntegration() {
        // Create tasks with different prefixes
        createTask("task-1", TaskStatus.RUNNING, "node-1");
        createTask("task-2", TaskStatus.RUNNING, "node-2");
        keyValueStore.put("nodes/node-1", "data");
        keyValueStore.put("workflows/wf-1", "data");

        // List only task keys
        List<String> taskKeys = keyValueStore.listKeys("tasks/");

        assertThat(taskKeys).hasSize(2);
        assertThat(taskKeys).containsExactlyInAnyOrder("tasks/task-1", "tasks/task-2");
    }

    @Test
    void testEventSubjectDetermination() {
        // Test different task types generate correct events
        createTask("build-task", "build", TaskStatus.RUNNING, "node-dead");
        createTask("test-task", "test", TaskStatus.RUNNING, "node-dead");
        createTask("deploy-task", "deploy", TaskStatus.RUNNING, "node-dead");

        orphanDetector.detectAndRecoverOrphans();

        assertThat(eventBus.publishedEvents).hasSize(3);

        // Verify correct event subjects
        assertThat(eventBus.publishedEvents)
                .extracting(Event::getSubject)
                .containsExactlyInAnyOrder("git.pushed", "build.completed", "tests.passed");
    }

    // Helper methods

    private void createTask(String taskId, TaskStatus status, String assignedTo) {
        createTask(taskId, "build", status, assignedTo);
    }

    private void createTask(String taskId, String type, TaskStatus status, String assignedTo) {
        Task task = Task.builder()
                .id(taskId)
                .workflowId("workflow-1")
                .type(type)
                .status(status)
                .assignedTo(assignedTo)
                .createdAt(Instant.now())
                .maxRetries(3)
                .build();

        keyValueStore.put("tasks/" + taskId, task);
    }

    // Test EventBus implementation
    private static class TestEventBus implements EventBus {
        private final List<Event> publishedEvents = new ArrayList<>();

        @Override
        public void publish(Event event) {
            publishedEvents.add(event);
        }

        @Override
        public Subscription subscribe(String subject, java.util.function.Consumer<Event> handler) {
            return () -> {};
        }
    }
}
