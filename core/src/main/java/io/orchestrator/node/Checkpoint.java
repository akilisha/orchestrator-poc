package io.orchestrator.node;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * Represents a checkpoint for a long-running task, allowing resumption after crash.
 */
public class Checkpoint {

    private final String taskId;
    private final Instant timestamp;
    private final double progressPercentage;
    private final Map<String, Object> state;

    private Checkpoint(Builder builder) {
        this.taskId = builder.taskId;
        this.timestamp = builder.timestamp != null ? builder.timestamp : Instant.now();
        this.progressPercentage = builder.progressPercentage;
        this.state = Map.copyOf(builder.state);
    }

    @JsonCreator
    public Checkpoint(
            @JsonProperty("taskId") String taskId,
            @JsonProperty("timestamp") Instant timestamp,
            @JsonProperty("progressPercentage") double progressPercentage,
            @JsonProperty("state") Map<String, Object> state) {
        this.taskId = taskId;
        this.timestamp = timestamp;
        this.progressPercentage = progressPercentage;
        this.state = state != null ? Map.copyOf(state) : Map.of();
    }
    
    public static Builder builder() {
        return new Builder();
    }
    
    public String getTaskId() {
        return taskId;
    }
    
    public Instant getTimestamp() {
        return timestamp;
    }
    
    public double getProgressPercentage() {
        return progressPercentage;
    }
    
    public Map<String, Object> getState() {
        return state;
    }
    
    @SuppressWarnings("unchecked")
    public <T> T getState(String key) {
        return (T) state.get(key);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;

        Checkpoint that = (Checkpoint) o;

        if (Double.compare(that.progressPercentage, progressPercentage) != 0) return false;
        if (!taskId.equals(that.taskId)) return false;
        if (!timestamp.equals(that.timestamp)) return false;
        return state.equals(that.state);
    }

    @Override
    public int hashCode() {
        int result;
        long temp;
        result = taskId.hashCode();
        result = 31 * result + timestamp.hashCode();
        temp = Double.doubleToLongBits(progressPercentage);
        result = 31 * result + (int) (temp ^ (temp >>> 32));
        result = 31 * result + state.hashCode();
        return result;
    }

    public static class Builder {
        private String taskId;
        private Instant timestamp = null;
        private double progressPercentage = 0.0;
        private final Map<String, Object> state = new HashMap<>();
        
        public Builder taskId(String taskId) {
            this.taskId = taskId;
            return this;
        }
        
        public Builder timestamp(Instant timestamp) {
            this.timestamp = timestamp;
            return this;
        }
        
        public Builder progressPercentage(double progressPercentage) {
            this.progressPercentage = progressPercentage;
            return this;
        }
        
        public Builder putState(String key, Object value) {
            this.state.put(key, value);
            return this;
        }
        
        public Checkpoint build() {
            if (taskId == null) {
                throw new IllegalStateException("Checkpoint requires taskId");
            }
            return new Checkpoint(this);
        }
    }
}



