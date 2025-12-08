package io.orchestrator.node;

import java.util.HashMap;
import java.util.Map;

public record Artifact(
        String id,
        String taskId,
        String type,
        String location,
        Map<String, Object> metadata
) {
    public Artifact {
        metadata = metadata != null ? Map.copyOf(metadata) : Map.of();
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String id;
        private String taskId;
        private String type;
        private String location;
        private final Map<String, Object> metadata = new HashMap<>();

        public Builder id(String id) {
            this.id = id;
            return this;
        }

        public Builder taskId(String taskId) {
            this.taskId = taskId;
            return this;
        }

        public Builder type(String type) {
            this.type = type;
            return this;
        }

        public Builder location(String location) {
            this.location = location;
            return this;
        }

        public Builder putMetadata(String key, Object value) {
            this.metadata.put(key, value);
            return this;
        }

        public Artifact build() {
            return new Artifact(id, taskId, type, location, metadata);
        }
    }
}


