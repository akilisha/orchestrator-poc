package io.orchestrator.storage;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class InMemoryKeyValueStoreTest {

    private InMemoryKeyValueStore store;

    @BeforeEach
    void setUp() {
        store = new InMemoryKeyValueStore();
    }

    @Test
    void testPutAndGet() {
        String key = "test/key";
        String value = "test-value";

        store.put(key, value);
        Optional<String> result = store.get(key, String.class);

        assertThat(result).isPresent();
        assertThat(result.get()).isEqualTo(value);
    }

    @Test
    void testGetNonExistent() {
        Optional<String> result = store.get("nonexistent", String.class);
        assertThat(result).isEmpty();
    }

    @Test
    void testDelete() {
        String key = "test/key";
        store.put(key, "value");

        assertThat(store.exists(key)).isTrue();

        store.delete(key);

        assertThat(store.exists(key)).isFalse();
        assertThat(store.get(key, String.class)).isEmpty();
    }

    @Test
    void testExists() {
        String key = "test/key";

        assertThat(store.exists(key)).isFalse();

        store.put(key, "value");

        assertThat(store.exists(key)).isTrue();
    }

    @Test
    void testCompareAndSet() {
        String key = "test/key";
        String initialValue = "initial";
        String newValue = "new";

        // First put initial value
        store.put(key, initialValue);

        // CAS should succeed when expected value matches
        boolean success = store.compareAndSet(key, initialValue, newValue);
        assertThat(success).isTrue();
        assertThat(store.get(key, String.class)).contains(newValue);

        // CAS should fail when expected value doesn't match
        boolean failure = store.compareAndSet(key, initialValue, "another");
        assertThat(failure).isFalse();
        assertThat(store.get(key, String.class)).contains(newValue);
    }

    @Test
    void testCompareAndSetWithNull() {
        String key = "test/key";
        String newValue = "new";

        // CAS should succeed when key doesn't exist (expected is null)
        boolean success = store.compareAndSet(key, null, newValue);
        assertThat(success).isTrue();
        assertThat(store.get(key, String.class)).contains(newValue);
    }

    @Test
    void testComplexObject() {
        String key = "test/complex";
        TestObject obj = new TestObject("name", 42);

        store.put(key, obj);
        Optional<TestObject> result = store.get(key, TestObject.class);

        assertThat(result).isPresent();
        assertThat(result.get().name).isEqualTo("name");
        assertThat(result.get().value).isEqualTo(42);
    }

    @Test
    void testListKeys() {
        // Store keys with different prefixes
        store.put("tasks/task-1", "value1");
        store.put("tasks/task-2", "value2");
        store.put("tasks/task-3", "value3");
        store.put("nodes/node-1", "value4");
        store.put("workflows/wf-1", "value5");

        // List keys with "tasks/" prefix
        List<String> taskKeys = store.listKeys("tasks/");

        assertThat(taskKeys).hasSize(3);
        assertThat(taskKeys).containsExactlyInAnyOrder("tasks/task-1", "tasks/task-2", "tasks/task-3");
    }

    @Test
    void testListKeysEmpty() {
        store.put("nodes/node-1", "value1");
        store.put("workflows/wf-1", "value2");

        // List keys with "tasks/" prefix (none exist)
        List<String> taskKeys = store.listKeys("tasks/");

        assertThat(taskKeys).isEmpty();
    }

    @Test
    void testListKeysAll() {
        store.put("tasks/task-1", "value1");
        store.put("nodes/node-1", "value2");
        store.put("workflows/wf-1", "value3");

        // List all keys (empty prefix)
        List<String> allKeys = store.listKeys("");

        assertThat(allKeys).hasSize(3);
        assertThat(allKeys).containsExactlyInAnyOrder("tasks/task-1", "nodes/node-1", "workflows/wf-1");
    }

    @Test
    void testListKeysSorted() {
        // Add keys in random order
        store.put("tasks/task-3", "value3");
        store.put("tasks/task-1", "value1");
        store.put("tasks/task-2", "value2");

        List<String> keys = store.listKeys("tasks/");

        // Should be sorted
        assertThat(keys).containsExactly("tasks/task-1", "tasks/task-2", "tasks/task-3");
    }

    static class TestObject {
        @JsonProperty
        String name;
        @JsonProperty
        int value;

        TestObject() {} // For Jackson

        @JsonCreator
        TestObject(@JsonProperty("name") String name, @JsonProperty("value") int value) {
            this.name = name;
            this.value = value;
        }
    }
}



