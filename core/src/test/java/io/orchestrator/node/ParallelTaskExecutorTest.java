package io.orchestrator.node;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.Callable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ParallelTaskExecutorTest {

    @Test
    void testExecuteAll() throws Exception {
        List<Callable<String>> tasks = List.of(
            () -> {
                Thread.sleep(100);
                return "task1";
            },
            () -> {
                Thread.sleep(100);
                return "task2";
            },
            () -> {
                Thread.sleep(100);
                return "task3";
            }
        );

        List<String> results = ParallelTaskExecutor.executeAll(tasks, Duration.ofSeconds(5));

        assertThat(results).hasSize(3);
        assertThat(results).containsExactly("task1", "task2", "task3");
    }

    @Test
    void testExecuteAllWithTimeout() {
        List<Callable<String>> tasks = List.of(
            () -> {
                Thread.sleep(2000);
                return "task1";
            }
        );

        assertThatThrownBy(() ->
            ParallelTaskExecutor.executeAll(tasks, Duration.ofMillis(500))
        ).isInstanceOf(RuntimeException.class)
         .hasMessageContaining("timed out");
    }

    @Test
    void testExecuteFirst() throws Exception {
        List<Callable<String>> tasks = List.of(
            () -> {
                Thread.sleep(200);
                return "slow";
            },
            () -> {
                Thread.sleep(50);
                return "fast";
            }
        );

        String result = ParallelTaskExecutor.executeFirst(tasks, Duration.ofSeconds(5));

        assertThat(result).isEqualTo("fast");
    }

    @Test
    void testExecuteWithTimeout() throws Exception {
        Callable<String> task = () -> {
            Thread.sleep(100);
            return "result";
        };

        String result = ParallelTaskExecutor.executeWithTimeout(task, Duration.ofSeconds(5));

        assertThat(result).isEqualTo("result");
    }

    @Test
    void testExecuteWithTimeoutExpired() {
        Callable<String> task = () -> {
            Thread.sleep(2000);
            return "result";
        };

        assertThatThrownBy(() ->
            ParallelTaskExecutor.executeWithTimeout(task, Duration.ofMillis(500))
        ).isInstanceOf(RuntimeException.class)
         .hasMessageContaining("timed out");
    }
}



