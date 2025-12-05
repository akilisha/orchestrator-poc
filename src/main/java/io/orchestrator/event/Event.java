package io.orchestrator.event;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * Represents an event in the workflow system.
 */
public class Event {
    
    private final String id;
    private final String subject;
    private final Map<String, Object> payload;
    private final Instant timestamp;
    private final String workflowId;
    
    private Event(Builder builder) {
        this.id = builder.id != null ? builder.id : generateId();
        this.subject = builder.subject;
        this.payload = Map.copyOf(builder.payload);
        this.timestamp = builder.timestamp != null ? builder.timestamp : Instant.now();
        this.workflowId = builder.workflowId;
    }
    
    private String generateId() {
        return "evt-" + System.currentTimeMillis() + "-" + System.nanoTime();
    }
    
    public static Builder builder() {
        return new Builder();
    }
    
    public String getId() {
        return id;
    }
    
    public String getSubject() {
        return subject;
    }
    
    public Map<String, Object> getPayload() {
        return payload;
    }
    
    @SuppressWarnings("unchecked")
    public <T> T getPayload(String key) {
        return (T) payload.get(key);
    }
    
    public String getPayloadString(String key) {
        Object value = payload.get(key);
        return value != null ? value.toString() : null;
    }
    
    public Instant getTimestamp() {
        return timestamp;
    }
    
    public String getWorkflowId() {
        return workflowId;
    }
    
    /**
     * Acknowledge this event. Used by event handlers to indicate successful processing.
     */
    public void ack() {
        // Implementation will be provided by EventBus
    }
    
    public static class Builder {
        private String id = null;
        private String subject;
        private final Map<String, Object> payload = new HashMap<>();
        private Instant timestamp = null;
        private String workflowId = null;
        
        public Builder id(String id) {
            this.id = id;
            return this;
        }
        
        public Builder subject(String subject) {
            this.subject = subject;
            return this;
        }
        
        public Builder putPayload(String key, Object value) {
            this.payload.put(key, value);
            return this;
        }
        
        public Builder timestamp(Instant timestamp) {
            this.timestamp = timestamp;
            return this;
        }
        
        public Builder workflowId(String workflowId) {
            this.workflowId = workflowId;
            return this;
        }
        
        public Event build() {
            if (subject == null) {
                throw new IllegalStateException("Event requires subject");
            }
            return new Event(this);
        }
    }
}
