package io.orchestrator.storage;

import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Interface for key-value storage operations.
 */
public interface KeyValueStore {
    
    /**
     * Get a value by key.
     * 
     * @param key the key
     * @param valueType the expected value type
     * @return the value if found, empty otherwise
     */
    <T> Optional<T> get(String key, Class<T> valueType);
    
    /**
     * Put a value with the given key.
     * 
     * @param key the key
     * @param value the value to store
     */
    <T> void put(String key, T value);
    
    /**
     * Delete a value by key.
     * 
     * @param key the key
     */
    void delete(String key);
    
    /**
     * Check if a key exists.
     * 
     * @param key the key
     * @return true if the key exists, false otherwise
     */
    boolean exists(String key);
    
    /**
     * Perform a compare-and-swap operation atomically.
     * 
     * @param key the key
     * @param expectedValue the expected current value (null if key should not exist)
     * @param newValue the new value to set
     * @return true if the CAS succeeded, false otherwise
     */
    <T> boolean compareAndSet(String key, T expectedValue, T newValue);
    
    /**
     * Watch for changes to a key.
     *
     * @param key the key to watch
     * @param handler the handler to call when the key changes
     * @return a watch that can be used to stop watching
     */
    Watch watch(String key, Consumer<Optional<Object>> handler);

    /**
     * List all keys with the given prefix.
     *
     * @param prefix the key prefix to search for
     * @return list of matching keys
     */
    List<String> listKeys(String prefix);

    /**
     * Represents an active watch.
     */
    interface Watch {
        /**
         * Stop watching the key.
         */
        void stop();
    }
}
