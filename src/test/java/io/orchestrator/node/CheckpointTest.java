package io.orchestrator.node;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class CheckpointTest {

    @Test
    void testCheckpointBuilder() {
        Checkpoint checkpoint = Checkpoint.builder()
                .taskId("task-1")
                .progressPercentage(50.0)
                .putState("step", "processing")
                .build();

        assertThat(checkpoint.getTaskId()).isEqualTo("task-1");
        assertThat(checkpoint.getProgressPercentage()).isEqualTo(50.0);
        assertThat(checkpoint.getTimestamp()).isNotNull();
        assertThat(checkpoint.<String>getState("step")).isEqualTo("processing");
    }

    @Test
    void testCheckpointJacksonSerialization() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());

        Instant timestamp = Instant.parse("2025-01-15T10:30:00Z");

        Checkpoint original = Checkpoint.builder()
                .taskId("task-1")
                .timestamp(timestamp)
                .progressPercentage(75.5)
                .putState("currentStep", "validation")
                .putState("itemsProcessed", 1500)
                .build();

        // Serialize to JSON
        String json = mapper.writeValueAsString(original);
        System.out.println("Serialized JSON: " + json);

        // Deserialize from JSON
        Checkpoint deserialized = mapper.readValue(json, Checkpoint.class);

        // Verify equality
        assertThat(deserialized).isEqualTo(original);
        assertThat(deserialized.getTaskId()).isEqualTo("task-1");
        assertThat(deserialized.getProgressPercentage()).isEqualTo(75.5);
        assertThat(deserialized.getTimestamp()).isEqualTo(timestamp);
        assertThat(deserialized.<String>getState("currentStep")).isEqualTo("validation");
        assertThat(deserialized.<Integer>getState("itemsProcessed")).isEqualTo(1500);
    }

    @Test
    void testCheckpointEquality() {
        Instant now = Instant.now();

        Checkpoint checkpoint1 = Checkpoint.builder()
                .taskId("task-1")
                .timestamp(now)
                .progressPercentage(50.0)
                .putState("key", "value")
                .build();

        Checkpoint checkpoint2 = Checkpoint.builder()
                .taskId("task-1")
                .timestamp(now)
                .progressPercentage(50.0)
                .putState("key", "value")
                .build();

        assertThat(checkpoint1).isEqualTo(checkpoint2);
        assertThat(checkpoint1.hashCode()).isEqualTo(checkpoint2.hashCode());
    }

    @Test
    void testCheckpointInequality_differentProgress() {
        Instant now = Instant.now();

        Checkpoint checkpoint1 = Checkpoint.builder()
                .taskId("task-1")
                .timestamp(now)
                .progressPercentage(50.0)
                .build();

        Checkpoint checkpoint2 = Checkpoint.builder()
                .taskId("task-1")
                .timestamp(now)
                .progressPercentage(75.0)
                .build();

        assertThat(checkpoint1).isNotEqualTo(checkpoint2);
    }
}
