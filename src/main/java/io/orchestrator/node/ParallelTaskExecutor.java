package io.orchestrator.node;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * Executes tasks in parallel using structured concurrency.
 * Provides safe parallel execution with automatic cancellation and resource cleanup.
 */
public class ParallelTaskExecutor {
    
    private static final Logger log = LoggerFactory.getLogger(ParallelTaskExecutor.class);
    
    /**
     * Execute multiple tasks in parallel, waiting for all to complete.
     * If any task fails, all remaining tasks are cancelled.
     * 
     * @param tasks tasks to execute
     * @param timeout maximum duration to wait
     * @return results in same order as input tasks
     */
    public static <T> List<T> executeAll(List<Callable<T>> tasks, Duration timeout) {
        try (var scope = new StructuredTaskScope.ShutdownOnFailure()) {
            List<StructuredTaskScope.Subtask<T>> subtasks = tasks.stream()
                .map(scope::fork)
                .collect(Collectors.toList());
            
            try {
                scope.joinUntil(Instant.now().plus(timeout));
                scope.throwIfFailed();
                
                return subtasks.stream()
                    .map(StructuredTaskScope.Subtask::get)
                    .collect(Collectors.toList());
                    
            } catch (TimeoutException e) {
                log.warn("Parallel execution timed out after {}", timeout);
                scope.shutdown();
                throw new RuntimeException("Parallel execution timed out", e);
            } catch (Exception e) {
                log.error("Error in parallel execution", e);
                scope.shutdown();
                throw new RuntimeException("Parallel execution failed", e);
            }
        }
    }
    
    /**
     * Execute tasks and return the first successful result.
     * All other tasks are cancelled when one succeeds.
     * 
     * @param tasks tasks to race
     * @param timeout maximum duration to wait
     * @return first successful result
     */
    public static <T> T executeFirst(List<Callable<T>> tasks, Duration timeout) {
        try (var scope = new StructuredTaskScope.ShutdownOnSuccess<T>()) {
            tasks.forEach(scope::fork);
            
            try {
                scope.joinUntil(Instant.now().plus(timeout));
                return scope.result();
                
            } catch (TimeoutException e) {
                log.warn("Task race timed out after {}", timeout);
                scope.shutdown();
                throw new RuntimeException("Task race timed out", e);
            } catch (Exception e) {
                log.error("Error in task race", e);
                scope.shutdown();
                throw new RuntimeException("Task race failed", e);
            }
        }
    }
    
    /**
     * Execute a task with timeout using structured concurrency.
     * 
     * @param task task to execute
     * @param timeout maximum duration
     * @return result
     */
    public static <T> T executeWithTimeout(Callable<T> task, Duration timeout) {
        try (var scope = new StructuredTaskScope.ShutdownOnFailure()) {
            StructuredTaskScope.Subtask<T> subtask = scope.fork(task);
            
            try {
                scope.joinUntil(Instant.now().plus(timeout));
                scope.throwIfFailed();
                return subtask.get();
                
            } catch (TimeoutException e) {
                log.warn("Task execution timed out after {}", timeout);
                scope.shutdown();
                throw new RuntimeException("Task execution timed out", e);
            } catch (Exception e) {
                log.error("Error in task execution", e);
                scope.shutdown();
                throw new RuntimeException("Task execution failed", e);
            }
        }
    }
}

