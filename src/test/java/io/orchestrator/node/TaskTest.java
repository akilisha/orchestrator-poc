package io.orchestrator.node;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TaskTest {

    @Test
    void testTaskBuilder() {
        Task task = Task.builder()
                .id("task-1")
                .workflowId("workflow-1")
                .type("build")
                .status(TaskStatus.READY)
                .addInputArtifact("artifact-1")
                .maxRetries(3)
                .build();

        assertThat(task.getId()).isEqualTo("task-1");
        assertThat(task.getWorkflowId()).isEqualTo("workflow-1");
        assertThat(task.getType()).isEqualTo("build");
        assertThat(task.getStatus()).isEqualTo(TaskStatus.READY);
        assertThat(task.getInputArtifacts()).containsExactly("artifact-1");
        assertThat(task.getMaxRetries()).isEqualTo(3);
        assertThat(task.getRetryCount()).isEqualTo(0);
    }

    @Test
    void testTaskBuilderRequiresId() {
        assertThatThrownBy(() -> Task.builder()
                .workflowId("workflow-1")
                .type("build")
                .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("requires id");
    }

    @Test
    void testTaskStatusTransitions() {
        Task task = Task.builder()
                .id("task-1")
                .workflowId("workflow-1")
                .type("build")
                .build();

        assertThat(task.getStatus()).isEqualTo(TaskStatus.READY);

        task.setStatus(TaskStatus.RUNNING);
        assertThat(task.getStatus()).isEqualTo(TaskStatus.RUNNING);

        task.setStatus(TaskStatus.COMPLETED);
        assertThat(task.getStatus()).isEqualTo(TaskStatus.COMPLETED);
    }

    @Test
    void testTaskRetryCount() {
        Task task = Task.builder()
                .id("task-1")
                .workflowId("workflow-1")
                .type("build")
                .retryCount(2)
                .maxRetries(5)
                .build();

        assertThat(task.getRetryCount()).isEqualTo(2);
        task.incrementRetryCount();
        assertThat(task.getRetryCount()).isEqualTo(3);
    }

    @Test
    void testTaskTimestamps() {
        Instant now = Instant.now();
        Task task = Task.builder()
                .id("task-1")
                .workflowId("workflow-1")
                .type("build")
                .createdAt(now)
                .startedAt(now.plusSeconds(5))
                .build();

        assertThat(task.getCreatedAt()).isEqualTo(now);
        assertThat(task.getStartedAt()).isEqualTo(now.plusSeconds(5));
    }

    @Test
    void testTaskEquality_identicalTasks() {
        Instant now = Instant.now();

        Task task1 = Task.builder()
                .id("task-1")
                .workflowId("workflow-1")
                .type("build")
                .status(TaskStatus.READY)
                .createdAt(now)
                .maxRetries(3)
                .addInputArtifact("artifact-1")
                .build();

        Task task2 = Task.builder()
                .id("task-1")
                .workflowId("workflow-1")
                .type("build")
                .status(TaskStatus.READY)
                .createdAt(now)
                .maxRetries(3)
                .addInputArtifact("artifact-1")
                .build();

        assertThat(task1).isEqualTo(task2);
        assertThat(task1.hashCode()).isEqualTo(task2.hashCode());
    }

    @Test
    void testTaskEquality_differentStatus() {
        Instant now = Instant.now();

        Task task1 = Task.builder()
                .id("task-1")
                .workflowId("workflow-1")
                .type("build")
                .status(TaskStatus.READY)
                .createdAt(now)
                .build();

        Task task2 = Task.builder()
                .id("task-1")
                .workflowId("workflow-1")
                .type("build")
                .status(TaskStatus.RUNNING)
                .createdAt(now)
                .build();

        assertThat(task1).isNotEqualTo(task2);
    }

    @Test
    void testTaskEquality_differentAssignment() {
        Instant now = Instant.now();

        Task task1 = Task.builder()
                .id("task-1")
                .workflowId("workflow-1")
                .type("build")
                .assignedTo(null)
                .createdAt(now)
                .build();

        Task task2 = Task.builder()
                .id("task-1")
                .workflowId("workflow-1")
                .type("build")
                .assignedTo("node-123")
                .createdAt(now)
                .build();

        assertThat(task1).isNotEqualTo(task2);
    }

    @Test
    void testTaskEquality_afterJsonSerialization() throws Exception {
        // This test simulates the CAS scenario where a Task is serialized to JSON
        // and then deserialized - they should still be equal
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());

        Instant now = Instant.parse("2025-01-15T10:30:00Z"); // Fixed timestamp for reproducibility

        Task original = Task.builder()
                .id("task-1")
                .workflowId("workflow-1")
                .type("build")
                .status(TaskStatus.READY)
                .createdAt(now)
                .maxRetries(3)
                .retryCount(0)
                .addInputArtifact("artifact-1")
                .putPayload("key1", "value1")
                .build();

        // Serialize to JSON
        String json = mapper.writeValueAsString(original);

        // Deserialize from JSON (creates new instance)
        Task deserialized = mapper.readValue(json, Task.class);

        // They should be equal even though they're different object instances
        assertThat(deserialized).isEqualTo(original);
        assertThat(deserialized.hashCode()).isEqualTo(original.hashCode());

        // Verify they're different objects
        assertThat(deserialized).isNotSameAs(original);
    }

    @Test
    void testTaskEquality_casScenario() throws Exception {
        // This test simulates the exact CAS scenario from NodeContextImpl
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());

        Instant now = Instant.parse("2025-01-15T10:30:00Z");

        // Create initial task (status=READY, assignedTo=null)
        Task initialTask = Task.builder()
                .id("task-1")
                .workflowId("workflow-1")
                .type("build")
                .status(TaskStatus.READY)
                .assignedTo(null)
                .createdAt(now)
                .maxRetries(3)
                .build();

        // Simulate storing in KV (serialize)
        String storedJson = mapper.writeValueAsString(initialTask);

        // Simulate reading from KV (deserialize - creates new instance)
        Task currentTask = mapper.readValue(storedJson, Task.class);

        // Create claimed version (status=RUNNING, assignedTo=node-123)
        Task claimedTask = Task.builder()
                .id(currentTask.getId())
                .workflowId(currentTask.getWorkflowId())
                .type(currentTask.getType())
                .status(TaskStatus.RUNNING)
                .assignedTo("node-123")
                .createdAt(currentTask.getCreatedAt())
                .maxRetries(currentTask.getMaxRetries())
                .retryCount(currentTask.getRetryCount())
                .startedAt(Instant.now())
                .build();

        // Simulate CAS: read current value from store again
        Task valueInStore = mapper.readValue(storedJson, Task.class);

        // CAS should succeed: currentTask equals valueInStore
        assertThat(currentTask).isEqualTo(valueInStore);

        // But claimedTask should NOT equal currentTask
        assertThat(claimedTask).isNotEqualTo(currentTask);
    }
}


