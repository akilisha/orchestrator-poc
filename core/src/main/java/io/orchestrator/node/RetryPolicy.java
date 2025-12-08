package io.orchestrator.node;

import io.orchestrator.config.NodeConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Random;

/**
 * Handles retry logic with exponential backoff.
 */
public class RetryPolicy {
    
    private static final Logger log = LoggerFactory.getLogger(RetryPolicy.class);
    private static final Random random = new Random();
    
    private final int maxAttempts;
    private final NodeConfig.RetryPolicy.BackoffType backoffType;
    private final long initialDelayMs;
    private final long maxDelayMs;
    private final double multiplier;
    private final boolean jitter;
    
    public RetryPolicy(NodeConfig.RetryPolicy retryConfig) {
        this.maxAttempts = retryConfig.maxAttempts();
        this.backoffType = retryConfig.backoffType();
        this.initialDelayMs = retryConfig.initialDelayMs();
        this.maxDelayMs = retryConfig.maxDelayMs();
        this.multiplier = retryConfig.multiplier();
        this.jitter = retryConfig.jitter();
    }
    
    /**
     * Calculate delay for the given attempt number (1-based).
     */
    public long calculateDelay(int attempt) {
        if (backoffType == NodeConfig.RetryPolicy.BackoffType.NONE) {
            return 0;
        }
        
        long delay;
        
        switch (backoffType) {
            case EXPONENTIAL:
                delay = (long) (initialDelayMs * Math.pow(multiplier, attempt - 1));
                break;
            case LINEAR:
                delay = initialDelayMs * attempt;
                break;
            case FIXED:
                delay = initialDelayMs;
                break;
            default:
                delay = initialDelayMs;
        }
        
        // Apply max delay cap
        delay = Math.min(delay, maxDelayMs);
        
        // Apply jitter if enabled
        if (jitter) {
            long jitterAmount = (long) (delay * 0.1); // 10% jitter
            delay = delay + random.nextInt((int) jitterAmount * 2) - (int) jitterAmount;
            delay = Math.max(0, delay); // Ensure non-negative
        }
        
        return delay;
    }
    
    /**
     * Check if we should retry based on attempt number.
     */
    public boolean shouldRetry(int attempt) {
        return attempt < maxAttempts;
    }
    
    /**
     * Get the maximum number of attempts.
     */
    public int getMaxAttempts() {
        return maxAttempts;
    }
    
    /**
     * Sleep for the calculated delay.
     */
    public void sleep(int attempt) throws InterruptedException {
        long delay = calculateDelay(attempt);
        if (delay > 0) {
            log.debug("Retry attempt {}, sleeping for {}ms", attempt, delay);
            Thread.sleep(delay);
        }
    }
}



