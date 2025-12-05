package io.orchestrator.event;

import java.util.function.Consumer;

/**
 * Interface for event publishing and subscription.
 */
public interface EventBus {
    
    /**
     * Publish an event to the event bus.
     * 
     * @param event the event to publish
     */
    void publish(Event event);
    
    /**
     * Subscribe to events on a subject.
     * 
     * @param subject the event subject to subscribe to
     * @param handler the handler function to process events
     * @return a subscription that can be used to unsubscribe
     */
    Subscription subscribe(String subject, Consumer<Event> handler);
    
    /**
     * Represents an active subscription.
     */
    interface Subscription {
        /**
         * Unsubscribe from the event subject.
         */
        void unsubscribe();
    }
}
