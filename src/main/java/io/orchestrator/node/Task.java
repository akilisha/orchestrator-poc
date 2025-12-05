package io.orchestrator.node;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Represents a workflow task.
 */
public class Task {

    private final String id;
    private final String workflowId;
    private final String type;
    private TaskStatus status;
    private String assignedTo;
    private final List<String> inputArtifacts;
    private final List<String> outputArtifacts;
    private final Instant createdAt;
    private Instant startedAt;
    private Instant completedAt;
    private int retryCount;
    private final int maxRetries;
    private String errorMessage;
    private final Map<String, Object> payload;

    private Task(Builder builder) {
        this.id = builder.id;
        this.workflowId = builder.workflowId;
        this.type = builder.type;
        this.status = builder.status;
        this.assignedTo = builder.assignedTo;
        this.inputArtifacts = List.copyOf(builder.inputArtifacts);
        this.outputArtifacts = new ArrayList<>(builder.outputArtifacts);
        this.createdAt = builder.createdAt != null ? builder.createdAt : Instant.now();
        this.startedAt = builder.startedAt;
        this.completedAt = builder.completedAt;
        this.retryCount = builder.retryCount;
        this.maxRetries = builder.maxRetries;
        this.errorMessage = builder.errorMessage;
        this.payload = Map.copyOf(builder.payload);
    }

    // ADD THIS - Jackson constructor
    @JsonCreator
    public Task(
            @JsonProperty("id") String id,
            @JsonProperty("workflowId") String workflowId,
            @JsonProperty("type") String type,
            @JsonProperty("status") TaskStatus status,
            @JsonProperty("assignedTo") String assignedTo,
            @JsonProperty("inputArtifacts") List<String> inputArtifacts,
            @JsonProperty("outputArtifacts") List<String> outputArtifacts,
            @JsonProperty("createdAt") Instant createdAt,
            @JsonProperty("startedAt") Instant startedAt,
            @JsonProperty("completedAt") Instant completedAt,
            @JsonProperty("retryCount") int retryCount,
            @JsonProperty("maxRetries") int maxRetries,
            @JsonProperty("errorMessage") String errorMessage,
            @JsonProperty("payload") Map<String, Object> payload) {
        this.id = id;
        this.workflowId = workflowId;
        this.type = type;
        this.status = status;
        this.assignedTo = assignedTo;
        this.inputArtifacts = inputArtifacts != null ? List.copyOf(inputArtifacts) : List.of();
        this.outputArtifacts = outputArtifacts != null ? List.copyOf(outputArtifacts) : List.of();
        this.createdAt = createdAt;
        this.startedAt = startedAt;
        this.completedAt = completedAt;
        this.retryCount = retryCount;
        this.maxRetries = maxRetries;
        this.errorMessage = errorMessage;
        this.payload = payload != null ? Map.copyOf(payload) : Map.of();
    }

    public static Builder builder() {
        return new Builder();
    }

    public String getId() {
        return id;
    }

    public String getWorkflowId() {
        return workflowId;
    }

    public String getType() {
        return type;
    }

    public TaskStatus getStatus() {
        return status;
    }

    public void setStatus(TaskStatus status) {
        this.status = status;
    }

    public String getAssignedTo() {
        return assignedTo;
    }

    public void setAssignedTo(String assignedTo) {
        this.assignedTo = assignedTo;
    }

    public List<String> getInputArtifacts() {
        return inputArtifacts;
    }

    public List<String> getOutputArtifacts() {
        return outputArtifacts;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public void setStartedAt(Instant startedAt) {
        this.startedAt = startedAt;
    }

    public Instant getCompletedAt() {
        return completedAt;
    }

    public void setCompletedAt(Instant completedAt) {
        this.completedAt = completedAt;
    }

    public int getRetryCount() {
        return retryCount;
    }

    public void incrementRetryCount() {
        this.retryCount++;
    }

    public int getMaxRetries() {
        return maxRetries;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    public Map<String, Object> getPayload() {
        return payload;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;

        Task task = (Task) o;

        if (retryCount != task.retryCount) return false;
        if (maxRetries != task.maxRetries) return false;
        if (!id.equals(task.id)) return false;
        if (!workflowId.equals(task.workflowId)) return false;
        if (!type.equals(task.type)) return false;
        if (status != task.status) return false;
        if (assignedTo != null ? !assignedTo.equals(task.assignedTo) : task.assignedTo != null) return false;
        if (!inputArtifacts.equals(task.inputArtifacts)) return false;
        if (!outputArtifacts.equals(task.outputArtifacts)) return false;
        if (!createdAt.equals(task.createdAt)) return false;
        if (startedAt != null ? !startedAt.equals(task.startedAt) : task.startedAt != null) return false;
        if (completedAt != null ? !completedAt.equals(task.completedAt) : task.completedAt != null) return false;
        if (errorMessage != null ? !errorMessage.equals(task.errorMessage) : task.errorMessage != null) return false;
        return payload.equals(task.payload);
    }

    @Override
    public int hashCode() {
        int result = id.hashCode();
        result = 31 * result + workflowId.hashCode();
        result = 31 * result + type.hashCode();
        result = 31 * result + status.hashCode();
        result = 31 * result + (assignedTo != null ? assignedTo.hashCode() : 0);
        result = 31 * result + inputArtifacts.hashCode();
        result = 31 * result + outputArtifacts.hashCode();
        result = 31 * result + createdAt.hashCode();
        result = 31 * result + (startedAt != null ? startedAt.hashCode() : 0);
        result = 31 * result + (completedAt != null ? completedAt.hashCode() : 0);
        result = 31 * result + retryCount;
        result = 31 * result + maxRetries;
        result = 31 * result + (errorMessage != null ? errorMessage.hashCode() : 0);
        result = 31 * result + payload.hashCode();
        return result;
    }

    public static class Builder {
        private String id;
        private String workflowId;
        private String type;
        private TaskStatus status = TaskStatus.READY;
        private String assignedTo = null;
        private final List<String> inputArtifacts = new ArrayList<>();
        private final List<String> outputArtifacts = new ArrayList<>();
        private Instant createdAt = null;
        private Instant startedAt = null;
        private Instant completedAt = null;
        private int retryCount = 0;
        private int maxRetries = 3;
        private String errorMessage = null;
        private final Map<String, Object> payload = new HashMap<>();

        public Builder id(String id) {
            this.id = id;
            return this;
        }

        public Builder workflowId(String workflowId) {
            this.workflowId = workflowId;
            return this;
        }

        public Builder type(String type) {
            this.type = type;
            return this;
        }

        public Builder status(TaskStatus status) {
            this.status = status;
            return this;
        }

        public Builder assignedTo(String assignedTo) {
            this.assignedTo = assignedTo;
            return this;
        }

        public Builder addInputArtifact(String artifactId) {
            this.inputArtifacts.add(artifactId);
            return this;
        }

        public Builder addOutputArtifact(String artifactId) {
            this.outputArtifacts.add(artifactId);
            return this;
        }

        public Builder createdAt(Instant createdAt) {
            this.createdAt = createdAt;
            return this;
        }

        public Builder startedAt(Instant startedAt) {
            this.startedAt = startedAt;
            return this;
        }

        public Builder completedAt(Instant completedAt) {
            this.completedAt = completedAt;
            return this;
        }

        public Builder retryCount(int retryCount) {
            this.retryCount = retryCount;
            return this;
        }

        public Builder maxRetries(int maxRetries) {
            this.maxRetries = maxRetries;
            return this;
        }

        public Builder errorMessage(String errorMessage) {
            this.errorMessage = errorMessage;
            return this;
        }

        public Builder putPayload(String key, Object value) {
            this.payload.put(key, value);
            return this;
        }

        public Task build() {
            if (id == null || workflowId == null || type == null) {
                throw new IllegalStateException("Task requires id, workflowId, and type");
            }
            return new Task(this);
        }
    }
}
