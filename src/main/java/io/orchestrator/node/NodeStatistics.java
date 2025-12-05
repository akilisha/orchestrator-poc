package io.orchestrator.node;

import java.time.Instant;
import java.util.Optional;

/**
 * Statistics for a node's execution history.
 */
public class NodeStatistics {
    
    private final int totalTasks;
    private final int successfulTasks;
    private final int failedTasks;
    private final long averageDurationMs;
    private final Instant lastExecutionTime;
    
    private NodeStatistics(Builder builder) {
        this.totalTasks = builder.totalTasks;
        this.successfulTasks = builder.successfulTasks;
        this.failedTasks = builder.failedTasks;
        this.averageDurationMs = builder.averageDurationMs;
        this.lastExecutionTime = builder.lastExecutionTime;
    }
    
    public static NodeStatistics empty() {
        return new Builder().build();
    }
    
    public static Builder builder() {
        return new Builder();
    }
    
    public int getTotalTasks() {
        return totalTasks;
    }
    
    public int getSuccessfulTasks() {
        return successfulTasks;
    }
    
    public int getFailedTasks() {
        return failedTasks;
    }
    
    public long getAverageDurationMs() {
        return averageDurationMs;
    }
    
    public Optional<Instant> getLastExecutionTime() {
        return Optional.ofNullable(lastExecutionTime);
    }
    
    public static class Builder {
        private int totalTasks = 0;
        private int successfulTasks = 0;
        private int failedTasks = 0;
        private long averageDurationMs = 0;
        private Instant lastExecutionTime = null;
        
        public Builder totalTasks(int totalTasks) {
            this.totalTasks = totalTasks;
            return this;
        }
        
        public Builder successfulTasks(int successfulTasks) {
            this.successfulTasks = successfulTasks;
            return this;
        }
        
        public Builder failedTasks(int failedTasks) {
            this.failedTasks = failedTasks;
            return this;
        }
        
        public Builder averageDurationMs(long averageDurationMs) {
            this.averageDurationMs = averageDurationMs;
            return this;
        }
        
        public Builder lastExecutionTime(Instant lastExecutionTime) {
            this.lastExecutionTime = lastExecutionTime;
            return this;
        }
        
        public NodeStatistics build() {
            return new NodeStatistics(this);
        }
    }
}



