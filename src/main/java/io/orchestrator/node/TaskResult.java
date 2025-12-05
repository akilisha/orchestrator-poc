package io.orchestrator.node;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public record TaskResult(
        boolean success,
        String errorMessage,
        long durationMs,
        List<String> artifacts,
        Map<String, Object> metadata
) {
    public TaskResult {
        artifacts = artifacts != null ? List.copyOf(artifacts) : List.of();
        metadata = metadata != null ? Map.copyOf(metadata) : Map.of();
    }

    // No naming conflicts with record!
    public static TaskResult ofSuccess() {
        return new TaskResult(true, null, 0, List.of(), Map.of());
    }

    public static TaskResult ofSuccess(long durationMs, List<String> artifacts) {
        return new TaskResult(true, null, durationMs, artifacts, Map.of());
    }

    public static TaskResult ofFailure(String errorMessage) {
        return new TaskResult(false, errorMessage, 0, List.of(), Map.of());
    }

    public static TaskResult ofFailure(String errorMessage, long durationMs) {
        return new TaskResult(false, errorMessage, durationMs, List.of(), Map.of());
    }

    // Builder for complex cases
    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private boolean success = false;
        private String errorMessage = null;
        private long durationMs = 0;
        private final List<String> artifacts = new ArrayList<>();
        private final Map<String, Object> metadata = new HashMap<>();

        public Builder success(boolean success) {
            this.success = success;
            return this;
        }

        public Builder errorMessage(String errorMessage) {
            this.errorMessage = errorMessage;
            return this;
        }

        public Builder durationMs(long durationMs) {
            this.durationMs = durationMs;
            return this;
        }

        public Builder addArtifact(String artifactId) {
            this.artifacts.add(artifactId);
            return this;
        }

        public Builder putMetadata(String key, Object value) {
            this.metadata.put(key, value);
            return this;
        }

        public TaskResult build() {
            return new TaskResult(success, errorMessage, durationMs,
                                  artifacts, metadata);
        }
    }
}


