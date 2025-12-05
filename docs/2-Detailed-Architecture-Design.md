# Event-Driven Workflow Orchestrator
## Detailed Architecture and Design

---

**Table of Contents**
- [1. Architecture Overview](#1-architecture-overview)
- [2. Key Design Decisions](#2-key-design-decisions)
- [3. Detailed Component Design](#3-detailed-component-design)
- [4. Data Model](#4-data-model)
- [5. Event Model](#5-event-model)
- [6. Operational Concerns](#6-operational-concerns)
- [7. Deployment Models](#7-deployment-models)
- [8. Configuration Reference](#8-configuration-reference)

---

## 1. Architecture Overview

The Event-Driven Workflow Orchestrator is built on a reconciliation-based architecture inspired by Kubernetes, where a controller maintains desired state and worker nodes reconcile actual state toward that desired state. The key innovation is that workflow execution is emergent—arising from nodes reacting to domain events rather than explicit DAG traversal.

### 1.1 Core Components

#### Controller

The central coordinator that manages node lifecycle, tracks workflow state, and ensures system health. Runs a continuous reconciliation loop that monitors node pools, detects failures, and scales capacity based on demand. Single controller per workflow instance, with metadata stored durably for crash recovery.

#### Worker Nodes

Long-lived worker processes that form elastic pools by task type. Each node subscribes to specific domain events, claims work via pull-based mechanism, executes tasks serially (one at a time), and publishes completion events. Nodes scale between configured min/max instances based on workload.

#### NATS Server

Unified messaging and storage substrate providing three critical services:
1. **JetStream** for durable event streaming with replay capability
2. **KV Store** for workflow metadata and state
3. **Core pub/sub** for fast inter-component communication

This eliminates impedance mismatch between message broker, database, and coordination service.

#### Metadata Store (NATS KV)

Source of truth for all workflow state. Stores workflow definitions, active node registry, task assignments, execution history, and artifact references. Provides atomic CAS operations for work-stealing, watch semantics for reactive updates, and ACID transactions for state changes.

#### Event Bus (NATS JetStream)

Durable event log that coordinates workflow execution. Events are persisted with replay capability, enabling recovery from controller crashes. Supports at-least-once delivery with acknowledgment, work queue semantics for load distribution, and subject-based routing for event targeting.

#### Plugin System

JAR-based plugin mechanism using Java ServiceLoader. Node implementations are discovered at runtime from plugin directory, enabling hot-deployment of new task types without controller restart. Plugins declare their type, event subscriptions, and execution logic.

#### Visitor Framework

Cross-cutting concern implementation using classic Visitor pattern. Visitors traverse the workflow DAG to implement logging, metrics collection, distributed tracing, debugging, chaos injection, and other operational capabilities without coupling to node implementations.

### 1.2 System Architecture

```
┌─────────────────────────────────────────┐
│             NATS Server                 │
│  ┌─────────────────────────────────┐   │
│  │ JetStream (durable events)      │   │
│  │ - git.pushed                    │   │
│  │ - build.completed               │   │
│  │ - tests.passed                  │   │
│  └─────────────────────────────────┘   │
│  ┌─────────────────────────────────┐   │
│  │ KV Store (metadata)             │   │
│  │ - config/*                      │   │
│  │ - nodes/*                       │   │
│  │ - tasks/*                       │   │
│  │ - artifacts/*                   │   │
│  └─────────────────────────────────┘   │
└─────────────────────────────────────────┘
         ↑              ↑
         │              │
    ┌────┴────┐    ┌───┴─────┐
    │ Control │    │  Node   │
    │   ler   │    │  Pool   │
    │         │    │         │
    │ • Recon │    │ • Event │
    │   Loop  │    │   Loop  │
    │ • Scale │    │ • Work  │
    │ • Health│    │   Steal │
    └─────────┘    └─────────┘
```

---

## 2. Key Design Decisions

### 2.1 Decision: Long-Lived Worker Nodes vs Ephemeral Task Executors

**Decision:** Nodes are long-lived workers that form elastic pools, not ephemeral task executors.

**Rationale:**

- **Resource Efficiency:** Node startup cost is amortized across many tasks. Creating JVM instances, loading classes, establishing NATS connections, and initializing resources happens once per node, not once per task.

- **Natural Backpressure:** With a fixed pool size (max_instances), the system naturally limits concurrency. When all nodes are busy, new events queue in JetStream rather than overwhelming the system.

- **Graceful Degradation:** During shutdown, nodes can finish their current task before terminating. With ephemeral executors, you'd need complex task checkpointing for every single operation.

- **Clear Resource Accounting:** Operations teams can reason about resource usage based on node pool sizes. "10 test nodes at 2GB each = 20GB max memory" is simple capacity planning.

- **State Preservation:** Nodes can maintain warm caches, connection pools, and initialized clients between tasks, significantly improving throughput for certain workloads.

**Trade-offs:** This design requires more sophisticated lifecycle management (heartbeats, orphan detection, graceful shutdown) compared to simple ephemeral executors.

### 2.2 Decision: Pull-Based Work Distribution

**Decision:** Nodes pull work from the controller rather than having work pushed to them.

**Rationale:**

- **Natural Load Balancing:** Fast nodes automatically take more work, slow nodes take less. No explicit load balancing algorithm needed.

- **Graceful Shutdown:** Nodes can stop pulling work when shutdown is requested, finishing current task without accepting new work.

- **Backpressure:** If nodes can't keep up, events naturally queue in JetStream. The system self-regulates.

- **Failure Isolation:** A slow or stuck node doesn't block other nodes. It simply stops pulling work.

- **Horizontal Scaling:** Adding nodes immediately increases capacity—they start pulling work automatically without reconfiguration.

### 2.3 Decision: No Workflow DSL

**Decision:** No declarative workflow definition language (no YAML pipelines, no BPMN, no Groovy scripts).

**Rationale:**

- **Loose Coupling:** Nodes don't know about each other, only about events. Adding a new stage doesn't require modifying existing stages.

- **Easier Evolution:** Changing workflow structure means changing event subscriptions in configuration, not rewriting workflow definitions.

- **Natural Composition:** Workflows can chain through events. One workflow publishes 'deploy.completed', another subscribes and continues the process.

- **Less Magic:** What you see is what you get. Node code is Java, configuration is YAML. No DSL to learn.

- **Type Safety:** Workflow logic is Java code compiled with full type checking, not YAML that fails at runtime.

**Trade-off:** Less immediate visual representation of workflow structure. The DAG is emergent, so teams need tooling to visualize event flow. We address this through the visitor pattern—a visualization visitor can traverse the runtime DAG.

### 2.4 Decision: NATS as Unified Substrate

**Decision:** Use NATS (with JetStream and KV) as the single substrate for events, state, and coordination.

**Rationale:**

Most orchestrators use separate components—a message broker (Kafka/RabbitMQ), a database (Postgres/Mongo), and a coordination service (etcd/Consul). This creates operational complexity and impedance mismatch. NATS provides all three in one:

- **JetStream:** Durable event streaming with persistence, replay, and at-least-once delivery
- **KV Store:** Fast key-value storage with CAS operations, watch semantics, and TTL support
- **Core NATS:** Low-latency pub/sub for fast inter-component communication
- **Embeddable:** Can run in-process for development, or as separate server for production
- **Operational Simplicity:** One thing to deploy, monitor, and maintain
- **Strong Consistency:** JetStream provides exactly-once semantics when needed

**Alternative:** Could make the substrate pluggable (Kafka + Postgres, RabbitMQ + Redis, etc.), but that adds significant complexity and testing burden. Better to optimize for one great implementation than provide mediocre support for many.

---

## 3. Detailed Component Design

### 3.1 Controller Design

The controller is the heart of the system, responsible for maintaining desired state through continuous reconciliation. It does not direct workflow execution (events do that), but ensures the infrastructure is healthy and properly scaled.

#### 3.1.1 Reconciliation Loop

The controller runs a continuous reconciliation loop (default: every 5 seconds) that performs these steps:

1. **Process Events:** Check JetStream for unacknowledged events that need node assignments
2. **Check Node Health:** Verify all active nodes are sending heartbeats (via KV store updates)
3. **Detect Orphans:** Find tasks marked as 'running' but assigned to nodes that haven't heartbeat recently
4. **Scale Node Pools:** For each node type, compare current instances against min/max and workload
5. **Spawn Nodes:** If workload exceeds capacity and under max_instances, spawn new nodes
6. **Terminate Nodes:** If nodes idle beyond timeout and above min_instances, gracefully terminate
7. **Update DAG:** Maintain adjacency list as nodes register/deregister for visitor traversal
8. **Check Completion:** For batch mode, detect when all tasks complete and initiate graceful shutdown

#### 3.1.2 Node Pool Management

For each node type (build, test, deploy, etc.), the controller maintains a pool with these characteristics:

- **min_instances:** Minimum nodes to keep running (warm pool for fast response)
- **max_instances:** Maximum concurrent nodes (resource limit and backpressure mechanism)
- **idle_timeout:** How long a node can be idle before termination (resource efficiency)
- **scaling_trigger:** Condition that triggers spawning new nodes (typically unacked events)
- **heartbeat_interval:** How often nodes must check in (default: 10 seconds)
- **heartbeat_timeout:** How long before a node is considered dead (default: 30 seconds)

#### 3.1.3 Failure Detection

The controller detects failures through multiple mechanisms:

- **Heartbeat Monitoring:** Nodes update `nodes/{id}/heartbeat` in KV every 10 seconds. Controller checks for stale heartbeats and marks nodes as unhealthy.

- **Task Orphan Detection:** Tasks marked 'running' but assigned to unhealthy nodes are considered orphaned. Controller republishes events to reassign work.

- **JetStream Redelivery:** Events not acknowledged within timeout are automatically redelivered by JetStream, providing built-in retry.

- **Self-Healing:** Controller automatically replaces unhealthy nodes without manual intervention, maintaining pool size targets.

### 3.2 Node Design

Nodes are autonomous workers that execute tasks in response to events. Each node type (build, test, deploy) is implemented as a Java class that subscribes to specific events and publishes results.

#### 3.2.1 Node Lifecycle

1. **Initialization:** Controller loads node class from JAR, assigns unique ID, provides NATS connection and KV store
2. **Registration:** Node writes metadata to `nodes/{id}` in KV, including type, subscriptions, status
3. **Event Loop:** Node enters infinite loop: subscribe to events → claim task → execute → publish result → repeat
4. **Heartbeat:** Every 10 seconds, update `nodes/{id}/heartbeat` timestamp in KV
5. **Idle Detection:** Track time since last task execution, self-report idle status to controller
6. **Graceful Shutdown:** On termination signal, finish current task, checkpoint state if needed, close resources
7. **Cleanup:** Remove node entry from KV, close NATS connection, release resources

#### 3.2.2 Work-Stealing Protocol

Nodes claim work using an atomic compare-and-swap protocol:

1. Node receives event from NATS subscription (e.g., 'build.completed')
2. Extract task ID from event payload
3. Attempt CAS operation on `tasks/{id}` in KV:
   - Read current task state
   - If status='ready' and assignedTo=null, update with status='running' and assignedTo=nodeId
   - If CAS succeeds, node owns the task
   - If CAS fails, another node claimed it—ack the event and continue
4. Execute task with exclusive ownership
5. Update task status to 'completed' or 'failed'
6. Publish completion event
7. Acknowledge original event in JetStream

**Why CAS?** This prevents multiple nodes from executing the same task (exactly-once execution). The atomic operation ensures only one node can claim any given task, even under concurrent load.

#### 3.2.3 Task Execution

Once a node claims a task, it executes through this process:

1. **Load Input Artifacts:** Query `artifacts/{input-ids}` from KV to get artifact locations (S3 URLs, Maven coordinates, etc.)
2. **Fetch Artifacts:** Download artifacts from external storage (S3, Docker registry, Maven repo)
3. **Execute Business Logic:** Run the actual task (compile code, run tests, deploy application)
4. **Handle Errors:** Catch exceptions, apply retry policy (exponential backoff), checkpoint state if long-running
5. **Store Output Artifacts:** Upload results to external storage, write metadata to `artifacts/{output-id}` in KV
6. **Update Task Status:** Mark task as 'completed' or 'failed' with result details
7. **Publish Event:** Emit completion event (e.g., 'build.completed') for downstream nodes

---

## 4. Data Model

All workflow state is stored in NATS KV with a hierarchical key structure.

### 4.1 Configuration

```yaml
Key: config/orchestrator.yaml
Value:
  nats:
    url: "nats://localhost:4222"
    jetstream: true
  reconciliation_interval: "5s"
  nodes:
    build:
      subscribes: ["git.pushed"]
      publishes: ["build.completed", "build.failed"]
      min_instances: 1
      max_instances: 5
      idle_timeout: "300s"
      retry:
        max_attempts: 3
        backoff: "exponential"
        initial_delay: "1s"
        max_delay: "60s"
```

### 4.2 Node Registry

```json
Key: nodes/{node-id}
Value: {
  "id": "build-1",
  "type": "build",
  "status": "idle",
  "subscriptions": ["git.pushed"],
  "started_at": "2025-01-15T10:30:00Z",
  "heartbeat": "2025-01-15T10:35:42Z",
  "current_task": null,
  "total_tasks_executed": 42,
  "total_failures": 3
}
```

### 4.3 Task Queue

```json
Key: tasks/{task-id}
Value: {
  "id": "task-12345",
  "workflow_id": "deploy-prod-v1.2.3",
  "type": "build",
  "status": "running",
  "assigned_to": "build-2",
  "input_artifacts": ["source-ref-789"],
  "output_artifacts": ["build-artifact-456"],
  "created_at": "2025-01-15T10:30:00Z",
  "started_at": "2025-01-15T10:30:05Z",
  "completed_at": null,
  "retry_count": 0,
  "max_retries": 3,
  "error_message": null
}
```

### 4.4 Artifacts

```json
Key: artifacts/{artifact-id}
Value: {
  "id": "build-artifact-456",
  "task_id": "task-12345",
  "type": "docker-image",
  "location": "docker.io/myorg/myapp:v1.2.3",
  "metadata": {
    "size_bytes": 142857280,
    "sha256": "abc123...",
    "created_at": "2025-01-15T10:35:00Z"
  }
}
```

### 4.5 Workflow State

```json
Key: workflows/{workflow-id}
Value: {
  "id": "deploy-prod-v1.2.3",
  "status": "running",
  "started_at": "2025-01-15T10:30:00Z",
  "completed_at": null,
  "total_tasks": 15,
  "completed_tasks": 8,
  "failed_tasks": 0,
  "trigger_event": "git.pushed",
  "metadata": {
    "commit_sha": "abc123",
    "branch": "main",
    "author": "user@example.com"
  }
}
```

---

## 5. Event Model

Events are published to NATS JetStream subjects and carry payloads that trigger workflow progression. Events are the primary coordination mechanism—nodes react to events, not to each other.

### 5.1 Event Structure

```json
Subject: build.completed
Payload: {
  "event_id": "evt-67890",
  "task_id": "task-12345",
  "workflow_id": "deploy-prod-v1.2.3",
  "timestamp": "2025-01-15T10:35:00Z",
  "source_node": "build-2",
  "status": "success",
  "artifacts": ["build-artifact-456"],
  "metadata": {
    "duration_ms": 45000,
    "exit_code": 0
  }
}
```

### 5.2 Standard Events

#### Domain Events
Application-specific events that drive workflow progression:
- `git.pushed` - Code committed to repository
- `build.completed` - Build finished successfully
- `build.failed` - Build failed
- `tests.passed` - All tests passed
- `tests.failed` - Some tests failed
- `deploy.completed` - Deployment succeeded
- `deploy.failed` - Deployment failed

#### System Events
Infrastructure events for coordination and control:
- `workflow.started` - New workflow instance initiated
- `workflow.completed` - All tasks finished successfully
- `workflow.failed` - Workflow terminated with errors
- `workflow.stopped` - Manual termination requested
- `node.registered` - New node joined pool
- `node.terminated` - Node shutdown completed
- `task.orphaned` - Task assigned to dead node

#### Control Events
Administrative events for system management:
- `controller.shutdown` - Graceful shutdown initiated
- `controller.scale_up` - Manual scale request
- `controller.scale_down` - Manual scale-down request
- `config.updated` - Configuration changed

---

## 6. Operational Concerns

### 6.1 Observability

Observability is achieved through the visitor pattern, allowing cross-cutting concerns without coupling to node implementations.

#### 6.1.1 Logging

Logging is implemented via LoggingVisitor that traverses the DAG and configures log levels dynamically:

- Per-node log level control (DEBUG, INFO, WARN, ERROR)
- Structured logging with correlation IDs (workflow_id, task_id, node_id)
- Automatic log aggregation by workflow instance
- Dynamic log level changes without restart (via visitor pattern)
- Integration with standard logging frameworks (SLF4J, Logback)

#### 6.1.2 Metrics

Metrics are collected via MetricsVisitor and exposed in Prometheus format:

- `orchestrator_nodes_total{type, status}` - Active node count by type and status
- `orchestrator_tasks_total{type, status}` - Task count by type and outcome
- `orchestrator_task_duration_seconds{type, quantile}` - Task execution time
- `orchestrator_events_total{subject}` - Events published by subject
- `orchestrator_events_unacked{subject}` - Queued events awaiting processing
- `orchestrator_controller_reconciliation_duration_seconds` - Reconciliation loop time
- `orchestrator_node_heartbeat_age_seconds{node_id}` - Time since last heartbeat

#### 6.1.3 Tracing

Distributed tracing follows OpenTelemetry standards with automatic span creation:

- Workflow-level trace (entire workflow execution as one trace)
- Task-level spans (each task execution as child span)
- Event propagation spans (event publish → event consume)
- Artifact operations spans (fetch from S3, write to registry)
- Automatic trace context propagation through NATS message headers
- Integration with Jaeger, Zipkin, or any OpenTelemetry backend

### 6.2 Failure Handling

The system provides multiple layers of failure handling to ensure reliability.

#### 6.2.1 Retry Policies

Configurable retry policies with exponential backoff:

```yaml
retry:
  max_attempts: 3
  backoff: "exponential"
  initial_delay: "1s"
  max_delay: "60s"
  multiplier: 2.0
  jitter: true

# Retry Schedule:
#   Attempt 1: immediate
#   Attempt 2: 1s + jitter
#   Attempt 3: 2s + jitter
#   Attempt 4: 4s + jitter
#   (fail after max_attempts exceeded)
```

#### 6.2.2 Checkpointing

Long-running tasks implement Checkpointable interface for crash recovery:

- Periodic state snapshots to KV store (configurable interval)
- Automatic checkpoint on graceful shutdown signal
- Resume from checkpoint after controller/node crash
- Checkpoint includes: progress percentage, intermediate results, retry count
- Optional: incremental checkpoints for large state (delta encoding)

#### 6.2.3 Dead Letter Queue

Tasks that exhaust retries move to dead letter queue for manual investigation:

- Failed tasks written to `dlq/tasks/{task-id}` in KV
- Includes full error context: stack traces, input artifacts, retry history
- REST API endpoint for DLQ inspection and resubmission
- Configurable DLQ retention policy (default: 30 days)
- Alerting integration when DLQ size exceeds threshold

### 6.3 Scaling and Performance

#### 6.3.1 Vertical Scaling

Single controller instance can handle significant load through modern Java features:

- Virtual threads enable millions of concurrent tasks per JVM
- Structured concurrency prevents thread leaks and orphaned operations
- Off-heap memory via Foreign Function & Memory API reduces GC pressure
- Connection pooling to NATS (one connection, multiplexed streams)
- Batch operations on KV store reduce round-trips

**Target Capacity (single controller):**
- 10,000+ concurrent tasks
- 1,000+ events/second throughput
- <100ms p99 task assignment latency
- 4 CPU cores, 8GB RAM

#### 6.3.2 Horizontal Scaling

Multiple controller instances for high availability and increased capacity:

- Controllers coordinate through NATS (leader election via KV)
- Work distribution across controllers (sharding by workflow_id hash)
- Automatic failover when leader controller crashes
- Consistent hashing for workflow-to-controller assignment
- Gradual rebalancing when controllers join/leave cluster

**Note:** Horizontal scaling is Phase 4 feature. Initial implementation targets single controller with vertical scaling, which handles most use cases.

### 6.4 Security

Security considerations for production deployments:

#### Authentication
NATS supports TLS client certificates, JWT tokens, or username/password. All components authenticate to NATS server. No anonymous access in production.

#### Authorization
NATS authorization controls which subjects each component can publish/subscribe to. Nodes can only subscribe to their configured events, only write to their own KV namespace.

#### Encryption
All NATS communication over TLS 1.3. Artifacts in external storage use at-rest encryption (S3 SSE, registry encryption). Sensitive config values encrypted in KV.

#### Audit Logging
All workflow actions logged with actor identification (which node, which user triggered). Immutable audit log in JetStream for compliance requirements.

#### Secret Management
Integration with HashiCorp Vault, AWS Secrets Manager, or Kubernetes Secrets. Nodes fetch secrets at runtime, never stored in configuration or KV.

#### Network Isolation
Nodes can run in separate network segments. Controller as API gateway, nodes in private network. Firewall rules limit NATS access.

---

## 7. Deployment Models

The orchestrator supports multiple deployment patterns depending on use case and scale requirements.

### 7.1 Embedded Mode (Development)

Everything runs in a single JVM process for local development and testing:

- NATS server embedded in controller process (in-memory mode)
- All nodes run as virtual threads within same JVM
- No external dependencies required
- Fast iteration cycle (code → run → test)
- Full feature parity with distributed mode
- Ideal for: local development, integration tests, demos

### 7.2 Single-Server Mode (Small Production)

Controller and NATS server on one machine, suitable for small deployments:

- NATS server as separate process (systemd service or Docker container)
- Controller as Java application (JAR or Docker container)
- Nodes spawn as virtual threads (lightweight)
- Persistent storage for NATS JetStream and KV (local disk or EBS)
- HTTP API for external access (webhooks, CI/CD integration)
- Ideal for: startups, internal tools, low-volume pipelines

### 7.3 Distributed Mode (Large Production)

Multi-node NATS cluster with multiple controller instances for high availability:

- NATS cluster (3+ servers) with JetStream replication
- Multiple controller instances for HA (leader election)
- Load balancer for HTTP API (health checks, session affinity)
- Shared persistent storage (EFS, NFS, or object storage)
- Monitoring stack (Prometheus, Grafana, Jaeger)
- Ideal for: enterprise, high-volume pipelines, mission-critical systems

### 7.4 Kubernetes Native

Full Kubernetes integration using operators and CRDs:

- Helm chart for easy installation
- Custom Resource Definition for Workflow objects
- Controller as Deployment (with HPA for auto-scaling)
- NATS cluster using StatefulSet
- Prometheus ServiceMonitor for metrics scraping
- PodSecurityPolicy and NetworkPolicy for isolation
- Integration with K8s RBAC for authorization
- Ideal for: cloud-native orgs, microservices architectures

---

## 8. Configuration Reference

Complete configuration schema with all available options:

```yaml
# orchestrator.yaml - Complete Configuration Example

# NATS Connection
nats:
  url: "nats://localhost:4222"
  jetstream: true
  credentials_file: "/path/to/nats.creds"  # Optional
  tls:
    enabled: true
    cert_file: "/path/to/client-cert.pem"
    key_file: "/path/to/client-key.pem"
    ca_file: "/path/to/ca-cert.pem"

# Controller Settings
controller:
  mode: "service"  # service | batch
  reconciliation_interval: "5s"
  heartbeat_timeout: "30s"
  orphan_detection_interval: "60s"
  
  # HTTP API (optional)
  api:
    enabled: true
    port: 8080
    cors_enabled: true
    auth:
      type: "jwt"  # none | basic | jwt
      secret: "${JWT_SECRET}"

  # Batch Mode Settings (only for mode=batch)
  batch:
    workflow_id: "deploy-prod-v1.2.3"
    exit_on_completion: true
    timeout: "1h"

# Node Pool Configurations
nodes:
  
  # Git webhook listener (entry point)
  git-webhook:
    class: "com.example.nodes.GitWebhookNode"
    subscribes: []
    publishes: ["git.pushed"]
    min_instances: 1
    max_instances: 1
    idle_timeout: "never"
    lifecycle: "persistent"
    config:
      webhook_port: 9000
      webhook_path: "/webhook/gitlab"
      webhook_secret: "${GITLAB_WEBHOOK_SECRET}"
  
  # Build nodes
  build:
    class: "com.example.nodes.BuildNode"
    subscribes: ["git.pushed"]
    publishes: ["build.completed", "build.failed"]
    min_instances: 1
    max_instances: 5
    idle_timeout: "300s"
    retry:
      max_attempts: 3
      backoff: "exponential"
      initial_delay: "1s"
      max_delay: "60s"
      multiplier: 2.0
      jitter: true
    config:
      maven_home: "/usr/share/maven"
      java_home: "/usr/lib/jvm/java-21"
      build_timeout: "600s"
  
  # Test nodes
  test:
    class: "com.example.nodes.TestNode"
    subscribes: ["build.completed"]
    publishes: ["tests.passed", "tests.failed"]
    min_instances: 2
    max_instances: 10
    idle_timeout: "300s"
    retry:
      max_attempts: 2
      backoff: "exponential"
      initial_delay: "2s"
      max_delay: "30s"
    config:
      test_parallelism: 4
      coverage_threshold: 80
      test_timeout: "300s"
  
  # Deploy nodes
  deploy:
    class: "com.example.nodes.DeployNode"
    subscribes: ["tests.passed"]
    publishes: ["deploy.completed", "deploy.failed"]
    min_instances: 1
    max_instances: 3
    idle_timeout: "never"
    retry:
      max_attempts: 1
      backoff: "none"
    config:
      kubectl_config: "/home/user/.kube/config"
      namespace: "production"
      rollout_timeout: "600s"

# Artifact Storage
artifacts:
  s3:
    bucket: "my-artifacts"
    region: "us-east-1"
    access_key_id: "${AWS_ACCESS_KEY_ID}"
    secret_access_key: "${AWS_SECRET_ACCESS_KEY}"
  
  docker:
    registry: "docker.io"
    username: "${DOCKER_USERNAME}"
    password: "${DOCKER_PASSWORD}"
  
  maven:
    repository_url: "https://repo.maven.apache.org/maven2"

# Observability
observability:
  logging:
    level: "INFO"  # TRACE | DEBUG | INFO | WARN | ERROR
    format: "json"  # text | json
    correlation_id_enabled: true
  
  metrics:
    enabled: true
    port: 9090
    path: "/metrics"
  
  tracing:
    enabled: true
    exporter: "jaeger"  # jaeger | zipkin | otlp
    endpoint: "http://localhost:14268/api/traces"
    sample_rate: 1.0

# Security
security:
  secrets:
    provider: "vault"  # vault | aws | k8s | env
    vault:
      address: "https://vault.example.com"
      token: "${VAULT_TOKEN}"
      path: "secret/data/orchestrator"

# Advanced
advanced:
  structured_concurrency:
    enabled: true
    timeout: "10m"
  
  virtual_threads:
    enabled: true
  
  foreign_memory:
    enabled: false  # Experimental
```

---

## 9. Conclusion

This architecture provides a solid foundation for building a production-grade, event-driven workflow orchestrator that is embeddable, scalable, and maintainable. The key innovations—reconciliation-based control, pull-based work distribution, NATS as unified substrate, and visitor pattern for observability—combine to create a system that is both powerful and operationally simple.

The design prioritizes developer experience while not compromising on production requirements. Developers get a library they can embed in their applications with minimal configuration. Operations teams get comprehensive observability, automatic failure recovery, and predictable scaling characteristics.

By avoiding workflow DSLs and explicit DAG traversal, the system achieves loose coupling that enables independent evolution of workflow stages. By using modern Java features, it achieves performance that rivals Go-based systems while maintaining Java's type safety and ecosystem advantages.

The phased roadmap ensures we can deliver value incrementally while building toward the full vision. Phase 1 delivers core orchestration capabilities. Phase 2 makes it production-ready. Phase 3 optimizes developer experience. Phase 4 adds advanced distributed features for enterprise scale.

This is a system designed to last—architecturally sound, operationally excellent, and aligned with modern software engineering practices.
