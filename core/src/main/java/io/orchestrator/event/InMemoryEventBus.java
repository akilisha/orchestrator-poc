package io.orchestrator.event;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * In-memory implementation of EventBus for development and testing.
 */
public class InMemoryEventBus implements EventBus {
    
    private static final Logger log = LoggerFactory.getLogger(InMemoryEventBus.class);
    
    private final Map<String, List<Consumer<Event>>> subscriptions = new ConcurrentHashMap<>();
    
    @Override
    public void publish(Event event) {
        String subject = event.getSubject();
        List<Consumer<Event>> handlers = subscriptions.get(subject);

        if (handlers != null && !handlers.isEmpty()) {
            log.debug("Publishing event {} to {} subscribers", event.getId(), handlers.size());

            // Deliver event to each subscriber asynchronously for parallel execution
            for (Consumer<Event> handler : handlers) {
                Thread.ofVirtual().start(() -> {
                    try {
                        handler.accept(event);
                    } catch (Exception e) {
                        log.error("Error handling event {} in subscriber", event.getId(), e);
                    }
                });
            }
        } else {
            log.debug("No subscribers for event subject: {}", subject);
        }
    }
    
    @Override
    public Subscription subscribe(String subject, Consumer<Event> handler) {
        subscriptions.computeIfAbsent(subject, k -> new CopyOnWriteArrayList<>()).add(handler);
        log.debug("Subscribed to subject: {}", subject);
        
        return new InMemorySubscription(subject, handler);
    }
    
    private class InMemorySubscription implements Subscription {
        private final String subject;
        private final Consumer<Event> handler;
        
        public InMemorySubscription(String subject, Consumer<Event> handler) {
            this.subject = subject;
            this.handler = handler;
        }
        
        @Override
        public void unsubscribe() {
            List<Consumer<Event>> handlers = subscriptions.get(subject);
            if (handlers != null) {
                handlers.remove(handler);
                if (handlers.isEmpty()) {
                    subscriptions.remove(subject);
                }
                log.debug("Unsubscribed from subject: {}", subject);
            }
        }
    }
}

