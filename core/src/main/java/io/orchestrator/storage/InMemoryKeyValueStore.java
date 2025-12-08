package io.orchestrator.storage;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.orchestrator.config.JSONConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * In-memory implementation of KeyValueStore for testing and development.
 */
public class InMemoryKeyValueStore implements KeyValueStore {

    private static final Logger log = LoggerFactory.getLogger(InMemoryKeyValueStore.class);

    private final Map<String, String> store = new ConcurrentHashMap<>();
    private final ObjectMapper objectMapper;

    public InMemoryKeyValueStore() {
        this.objectMapper = JSONConfig.objectMapper();
    }

    @Override
    public <T> Optional<T> get(String key, Class<T> valueType) {
        try {
            String json = store.get(key);
            if (json == null) {
                return Optional.empty();
            }
            T value = objectMapper.readValue(json, valueType);
            return Optional.of(value);
        } catch (Exception e) {
            log.error("Error getting key {}", key, e);
            return Optional.empty();
        }
    }

    @Override
    public <T> void put(String key, T value) {
        try {
            String json = objectMapper.writeValueAsString(value);
            store.put(key, json);
            log.debug("Stored key {}", key);
        } catch (Exception e) {
            log.error("Error putting key {}", key, e);
            throw new RuntimeException(StringTemplate.STR."Failed to store value for key: \{key}", e);
        }
    }

    @Override
    public void delete(String key) {
        store.remove(key);
        log.debug("Deleted key {}", key);
    }

    @Override
    public boolean exists(String key) {
        return store.containsKey(key);
    }

    @Override
    public <T> boolean compareAndSet(String key, T expectedValue, T newValue) {
        try {
            String currentJson = store.get(key);
            T currentValue = null;

            if (currentJson != null) {
                @SuppressWarnings("unchecked")
                Class<T> valueType = (Class<T>) (expectedValue != null ? expectedValue.getClass() : newValue.getClass());
                currentValue = objectMapper.readValue(currentJson, valueType);
            }

            // Compare
            if (!equals(currentValue, expectedValue)) {
                return false;
            }

            // Set new value
            String newJson = objectMapper.writeValueAsString(newValue);
            store.put(key, newJson);
            return true;

        } catch (Exception e) {
            log.error("Error in compareAndSet for key {}", key, e);
            return false;
        }
    }

    private boolean equals(Object a, Object b) {
        if (a == b) return true;
        if (a == null || b == null) return false;
        return a.equals(b);
    }

    @Override
    public Watch watch(String key, Consumer<Optional<Object>> handler) {
        // Simple watch implementation - just call handler once with current value
        Optional<Object> current = get(key, Object.class);
        handler.accept(current);
        return () -> {
        }; // No-op stop
    }

    @Override
    public List<String> listKeys(String prefix) {
        return store.keySet().stream()
                .filter(key -> key.startsWith(prefix))
                .sorted()
                .collect(Collectors.toList());
    }
}



