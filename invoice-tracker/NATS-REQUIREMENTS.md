# NATS Integration Requirements

Based on the invoice-tracker workflow analysis, here are the specific NATS features and implementations we need.

---

## 1. NatsEventBus (JetStream)

### Requirements from Invoice Tracker

| Requirement | Why | NATS Feature |
|-------------|-----|--------------|
| **Guaranteed Delivery** | Can't lose invoice inquiries | JetStream persistence |
| **Message Replay** | Reprocess failed workflows (e.g., LLM timeout) | JetStream replay by sequence |
| **Consumer Acknowledgment** | Node confirms processing before message deletion | Consumer ACK with timeout |
| **Message Deduplication** | Prevent duplicate email responses | Message ID + idempotency |
| **Wildcard Subscriptions** | PaymentDetailsNode listens to `invoice.inquiry.*` | NATS subject wildcards (`*`, `>`) |
| **Consumer Groups** | Only one instance processes each email | JetStream durable consumers |

### Implementation: NatsEventBus.java

```java
public class NatsEventBus implements EventBus {

    private final Connection natsConnection;
    private final JetStream jetStream;
    private final Map<String, JetStreamSubscription> subscriptions;

    public NatsEventBus(String natsUrl) {
        // Connect to NATS with JetStream
        this.natsConnection = Nats.connect(natsUrl);
        this.jetStream = natsConnection.jetStream();

        // Create stream for workflow events
        createStream("WORKFLOWS", "workflow.*", "email.*", "invoice.*", "payment.*");
    }

    @Override
    public void publish(Event event) {
        // Publish to JetStream with message ID for deduplication
        PublishAck ack = jetStream.publish(
            event.getSubject(),
            serializeEvent(event).getBytes(),
            PublishOptions.builder()
                .messageId(event.getId()) // Deduplication
                .build()
        );
    }

    @Override
    public void subscribe(String subject, EventHandler handler) {
        // Create durable consumer (survives restart)
        PushSubscribeOptions options = PushSubscribeOptions.builder()
            .durable("orchestrator-" + sanitize(subject))
            .deliverSubject("deliver." + subject)
            .build();

        JetStreamSubscription sub = jetStream.subscribe(
            subject,
            message -> {
                Event event = deserializeEvent(message.getData());
                try {
                    handler.handle(event);
                    message.ack(); // Acknowledge successful processing
                } catch (Exception e) {
                    message.nak(); // Negative ack - retry
                }
            },
            false, // not auto-ack
            options
        );

        subscriptions.put(subject, sub);
    }

    private void createStream(String streamName, String... subjects) {
        StreamConfiguration config = StreamConfiguration.builder()
            .name(streamName)
            .subjects(Arrays.asList(subjects))
            .storageType(StorageType.File) // Persist to disk
            .retentionPolicy(RetentionPolicy.WorkQueue) // Delete after ack
            .maxAge(Duration.ofDays(7)) // Max message age
            .build();

        jetStreamManagement.addStream(config);
    }
}
```

---

## 2. NatsKeyValueStore

### Requirements from Invoice Tracker

| Requirement | Why | NATS Feature |
|-------------|-----|--------------|
| **Persistent State** | Gmail cursor survives restarts | KV bucket with file storage |
| **Workflow Context** | Share state between nodes | KV with TTL for cleanup |
| **TTL Support** | Auto-delete workflow data after 24h | Bucket-level or key-level TTL |
| **Watch Capability** | Monitor workflow progress (optional) | KV watch API |
| **Atomic Operations** | Update cursor atomically | KV revision/CAS |

### Key Naming Convention

```
gmail/cursor                              # Persistent (no TTL)
workflows/{workflow_id}/email             # TTL: 24h
workflows/{workflow_id}/attachments       # TTL: 24h
workflows/{workflow_id}/invoice           # TTL: 24h
workflows/{workflow_id}/payment_status    # TTL: 24h
workflows/{workflow_id}/response_sent     # TTL: 24h
nodes/{node_id}/heartbeat                 # TTL: 30s
```

### Implementation: NatsKeyValueStore.java

```java
public class NatsKeyValueStore implements KeyValueStore {

    private final KeyValue kvBucket;

    public NatsKeyValueStore(Connection natsConnection) throws IOException, JetStreamApiException {
        JetStreamManagement jsm = natsConnection.jetStreamManagement();

        // Create KV bucket
        KeyValueConfiguration config = KeyValueConfiguration.builder()
            .name("orchestrator")
            .storageType(StorageType.File)
            .maxHistoryPerKey(5) // Keep last 5 revisions
            .ttl(Duration.ofHours(24)) // Default TTL
            .build();

        this.kvBucket = natsConnection.keyValue("orchestrator");
    }

    @Override
    public void put(String key, String value) {
        try {
            kvBucket.put(key, value.getBytes(StandardCharsets.UTF_8));
        } catch (IOException | JetStreamApiException e) {
            throw new RuntimeException("Failed to store key: " + key, e);
        }
    }

    @Override
    public Optional<String> get(String key) {
        try {
            KeyValueEntry entry = kvBucket.get(key);
            if (entry == null || entry.getValue() == null) {
                return Optional.empty();
            }
            return Optional.of(new String(entry.getValue(), StandardCharsets.UTF_8));
        } catch (IOException | JetStreamApiException e) {
            throw new RuntimeException("Failed to retrieve key: " + key, e);
        }
    }

    @Override
    public void delete(String key) {
        try {
            kvBucket.delete(key);
        } catch (IOException | JetStreamApiException e) {
            throw new RuntimeException("Failed to delete key: " + key, e);
        }
    }

    /**
     * Watch for changes to keys (useful for monitoring workflow progress)
     */
    public void watch(String keyPrefix, KeyValueWatcher watcher) {
        kvBucket.watch(keyPrefix, watcher);
    }
}
```

---

## 3. Configuration: Support Both InMemory and NATS

Update `OrchestratorConfig` to support implementation selection:

```java
public record OrchestratorConfig(
    String eventBusType,     // "inmemory" or "nats"
    String kvStoreType,      // "inmemory" or "nats"
    String natsUrl,          // "nats://localhost:4222"
    Map<String, NodeConfig> nodeConfigs
) {
    public static OrchestratorConfig withNats(String natsUrl) {
        return new OrchestratorConfig(
            "nats",
            "nats",
            natsUrl,
            Map.of()
        );
    }

    public static OrchestratorConfig withInMemory() {
        return new OrchestratorConfig(
            "inmemory",
            "inmemory",
            null,
            Map.of()
        );
    }
}
```

Update `Orchestrator.java`:

```java
private EventBus createEventBus(OrchestratorConfig config) {
    return switch (config.eventBusType()) {
        case "nats" -> new NatsEventBus(config.natsUrl());
        case "inmemory" -> new InMemoryEventBus();
        default -> throw new IllegalArgumentException("Unknown event bus type: " + config.eventBusType());
    };
}

private KeyValueStore createKeyValueStore(OrchestratorConfig config) {
    return switch (config.kvStoreType()) {
        case "nats" -> new NatsKeyValueStore(natsConnection);
        case "inmemory" -> new InMemoryKeyValueStore();
        default -> throw new IllegalArgumentException("Unknown KV store type: " + config.kvStoreType());
    };
}
```

---

## 4. Docker Compose Setup

```yaml
version: '3.8'

services:
  nats:
    image: nats:2.10-alpine
    container_name: orchestrator-nats
    ports:
      - "4222:4222"   # Client connections
      - "8222:8222"   # HTTP monitoring
      - "6222:6222"   # Routing
    command:
      - "-js"          # Enable JetStream
      - "-sd"          # Store directory
      - "/data"
      - "-m"           # Enable monitoring
      - "8222"
    volumes:
      - nats-data:/data
    healthcheck:
      test: ["CMD", "nats", "server", "check"]
      interval: 10s
      timeout: 5s
      retries: 3

volumes:
  nats-data:
```

Start with: `docker-compose up -d`

Access monitoring: http://localhost:8222

---

## 5. Gradle Dependencies

Add to `core/build.gradle`:

```gradle
dependencies {
    // NATS client with JetStream support
    implementation 'io.nats:jnats:2.17.1'

    // Existing dependencies...
}
```

---

## 6. Migration Path

### Phase 1: Keep InMemory as Default (Teaching/Demo)
- InMemory implementations remain in core
- Used by existing CI/CD plugin demos
- Fast, simple, no external dependencies

### Phase 2: Add NATS Implementations
- Create `NatsEventBus` and `NatsKeyValueStore`
- Add factory pattern to `Orchestrator`
- Invoice-tracker uses NATS by default

### Phase 3: Runtime Selection
- Allow configuration via environment variables
- Example: `ORCHESTRATOR_EVENT_BUS=nats ORCHESTRATOR_NATS_URL=nats://localhost:4222`

---

## 7. Key Differences: InMemory vs NATS

| Feature | InMemory | NATS |
|---------|----------|------|
| **Persistence** | Lost on restart | Survives restart |
| **Scalability** | Single JVM | Multiple instances |
| **Message Replay** | No | Yes (JetStream) |
| **External Monitoring** | No | Yes (NATS CLI, HTTP) |
| **Setup Complexity** | None | Docker/NATS server |
| **Best For** | Demos, teaching, tests | Production, distributed systems |

---

## Next Steps

1. ✅ Workflow design complete (DESIGN.md)
2. ✅ NATS requirements identified (this document)
3. ⬜ Implement `NatsEventBus`
4. ⬜ Implement `NatsKeyValueStore`
5. ⬜ Create `docker-compose.yml`
6. ⬜ Update `Orchestrator` with factory pattern
7. ⬜ Test invoice-tracker with NATS
8. ⬜ Add real Gmail/OpenAI integrations
