package io.orchestrator.event;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.nats.client.*;
import io.nats.client.api.PublishAck;
import io.orchestrator.config.JSONConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/**
 * NATS JetStream implementation of EventBus.
 */
public class NatsEventBus implements EventBus {

    private static final Logger log = LoggerFactory.getLogger(NatsEventBus.class);

    private final JetStream jetStream;
    private final ObjectMapper objectMapper;

    public NatsEventBus(Connection connection) throws IOException, JetStreamApiException {
        this.jetStream = connection.jetStream();
        this.objectMapper = JSONConfig.objectMapper();
    }

    @Override
    public void publish(Event event) {
        try {
            String subject = event.getSubject();
            String payload = serializeEvent(event);

            CompletableFuture<PublishAck> future =
                jetStream.publishAsync(subject, payload.getBytes(StandardCharsets.UTF_8));

            future.whenComplete((ack, throwable) -> {
                if (throwable != null) {
                    log.error("Failed to publish event {} to subject {}", event.getId(), subject, throwable);
                } else {
                    log.debug("Published event {} to subject {}", event.getId(), subject);
                }
            });

        } catch (Exception e) {
            log.error("Error publishing event {}", event.getId(), e);
            throw new RuntimeException("Failed to publish event", e);
        }
    }

    @Override
    public Subscription subscribe(String subject, Consumer<Event> handler) {
        try {
            PushSubscribeOptions options = PushSubscribeOptions.builder()
                .durable("orchestrator-" + subject.replace(".", "-"))
                .build();

            JetStreamSubscription subscription = jetStream.subscribe(subject, options);

            // Start message handler in background
            CompletableFuture.runAsync(() -> {
                try {
                    while (true) {
                        Message msg = subscription.nextMessage(1000); // 1 second timeout
                        if (msg != null) {
                            try {
                                Event event = deserializeEvent(msg);
                                handler.accept(event);
                                msg.ack();
                            } catch (Exception e) {
                                log.error("Error handling event from subject {}", subject, e);
                                msg.nak(); // Negative acknowledgment - will be redelivered
                            }
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    log.info("Subscription interrupted for subject {}", subject);
                } catch (Exception e) {
                    log.error("Error in subscription loop for subject {}", subject, e);
                }
            });

            return new NatsSubscription(subscription);

        } catch (Exception e) {
            log.error("Error subscribing to subject {}", subject, e);
            throw new RuntimeException("Failed to subscribe to subject: " + subject, e);
        }
    }

    private String serializeEvent(Event event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (Exception e) {
            log.error("Error serializing event", e);
            throw new RuntimeException("Failed to serialize event", e);
        }
    }

    private Event deserializeEvent(Message msg) {
        try {
            String json = new String(msg.getData(), StandardCharsets.UTF_8);
            return objectMapper.readValue(json, Event.class);
        } catch (Exception e) {
            log.error("Error deserializing event", e);
            // Return a basic event as fallback
            return Event.builder()
                .subject(msg.getSubject())
                .build();
        }
    }

    private static class NatsSubscription implements Subscription {
        private final JetStreamSubscription subscription;

        public NatsSubscription(JetStreamSubscription subscription) {
            this.subscription = subscription;
        }

        @Override
        public void unsubscribe() {
            try {
                subscription.unsubscribe();
            } catch (Exception e) {
                log.error("Error unsubscribing", e);
            }
        }
    }
}

