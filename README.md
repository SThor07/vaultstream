# VaultStream

Fault-tolerant distributed payment processing engine with RAFT consensus, Kafka event streaming, and real-time observability.

---

## Architecture

VaultStream accepts payment submissions through a REST API gateway that enforces request validation, idempotency deduplication via Redis, and circuit-breaker-protected forwarding to a RAFT-replicated ledger cluster. Each submitted payment is written to the RAFT log, replicated to a quorum of ledger nodes over gRPC, then atomically committed to PostgreSQL and cached in Redis — ensuring durability even if individual nodes crash mid-replication. When the ledger cluster is unreachable and the circuit breaker opens, the gateway falls back to publishing the payment to a Kafka dead-letter topic, preserving it for later reprocessing without surfacing failures to the caller. Both services expose Prometheus-compatible metrics for throughput, duplicate rate, circuit breaker state, and JVM health, aggregated in a Grafana dashboard for real-time observability.

```
  REST Client
      │
      │  POST /api/v1/payments
      ▼
  ┌────────────────────────────────────────────────────┐
  │               API Gateway  :8080                   │
  │  • Bean Validation          • Idempotency (Redis)  │
  │  • @CircuitBreaker + @Retry • Micrometer metrics   │
  └──────────────────┬─────────────────┬───────────────┘
         HTTP (primary path)           │ Kafka publish
         POST /internal/payments       │ (fallback when circuit open)
                     │                 ▼
                     │      ┌──────────────────────┐
                     │      │    Kafka  :9092       │
                     │      │  payment.submitted    │
                     │      │  payment.fallback     │
                     │      └──────────────────────┘
                     ▼
  ┌────────────────────────────────────────────────────┐
  │           RAFT Ledger Cluster                      │
  │                                                    │
  │   Node-A :8081 / gRPC :9090  ◄──── leader         │
  │       ▲               │  RAFT heartbeats           │
  │       │               ▼  + vote requests           │
  │   Node-B :8082     Node-C :8083                   │
  │   gRPC :9001       gRPC :9002                     │
  │   (follower)       (follower)                     │
  └──────────────┬──────────────────────┬─────────────┘
                 │ JDBC  (majority      │
                 │ quorum commit)       │ cache-aside
                 ▼                      ▼
  ┌──────────────────────┐   ┌────────────────────────┐
  │   PostgreSQL 16      │   │       Redis 7          │
  │       :5432          │   │       :6379            │
  │   payments table     │   │   30 s TTL per txn     │
  │   Flyway migrations  │   │   key: payment:{id}    │
  └──────────────────────┘   └────────────────────────┘

  ┌────────────────────────────────────────────────────┐
  │  Prometheus :9090  ←  scrapes :8080 and :8081      │
  │  Grafana    :3000  ←  queries Prometheus           │
  └────────────────────────────────────────────────────┘
```

---

## Tech stack

| Component | Technology | Why |
|---|---|---|
| API layer | Java 21, Spring Boot 3.3 | LTS release; Spring Boot 3's first-class `RestClient`, native `@CircuitBreaker` integration, and auto-configured Micrometer reduce boilerplate while keeping the path to GraalVM native images open |
| Event bus | Apache Kafka (KRaft) | Replayable ordered log; audit trail for payments; no Zookeeper dependency |
| Consensus | RAFT over gRPC | Embedded leader election without external coordinator; majority quorum guarantees write consistency under node failures |
| Persistence | PostgreSQL 16 + Flyway | ACID transactions for payment commits; schema versioning via migrations |
| Cache | Redis 7 (cache-aside, 30 s TTL) | Balance lookup speed; 30 s TTL chosen at p95 gap between consecutive payments from same account |
| Fault tolerance | Resilience4j (circuit breaker + retry) | Prevents cascade failures when ledger is slow; fallback queues to Kafka dead-letter topic |
| Observability | Micrometer + Prometheus + Grafana | Custom payment throughput, duplicate rate, and circuit breaker state metrics |
| Testing | JUnit 5, Mockito, Testcontainers | Unit + integration coverage; Testcontainers for real Kafka/Postgres in CI |

---

## Architecture decisions

### ADR-001: RAFT over gRPC instead of Apache Zookeeper

**Context:** The ledger nodes need distributed consensus for payment commits.

**Decision:** Implement RAFT directly over gRPC within the ledger nodes.

**Rationale:** Zookeeper adds a third distributed system to operate and monitor alongside Kafka and PostgreSQL. Embedding RAFT means consensus is colocated with the data, eliminating a network hop and an external failure domain. The tradeoff is implementation complexity — mitigated here by a focused implementation covering only the core RAFT invariants (leader election, log replication, majority commit) without snapshotting or dynamic membership.

---

### ADR-002: Kafka over RabbitMQ for payment event streaming

**Context:** Payment submissions need async processing with failure recovery.

**Decision:** Apache Kafka with KRaft mode (no Zookeeper).

**Rationale:** Kafka's log-based storage enables consumer group replay on failure — if the ledger crashes mid-processing, the consumer offset rewinds and reprocesses without data loss. RabbitMQ's push model deletes messages after consumption, making failure recovery and audit logging significantly harder. In financial systems, the event log is the source of truth. KRaft mode eliminates the Zookeeper dependency that previously made Kafka operationally heavy.

---

### ADR-003: Redis TTL of 30 seconds for balance cache

**Context:** Every payment lookup hits PostgreSQL for balance validation, creating read pressure at scale.

**Decision:** Cache-aside pattern with 30-second TTL.

**Rationale:** TTL is a deliberate product tradeoff between consistency and read throughput. Longer TTLs risk serving stale balances during rapid successive transactions — a real risk in payment systems that can cause overdraft or incorrect fraud signals. Shorter TTLs reduce cache effectiveness under load. 30 seconds represents the p95 inter-transaction gap for consumer payment behavior, making it the inflection point where cache hit rate stays high without meaningful consistency risk. On cache failure, the service falls back to PostgreSQL without surfacing errors to the client.

---

## Running locally

### Prerequisites

- Java 21+ (`java --version`)
- Docker Desktop running (`docker info`)
- Gradle 8.x — or use the included `./gradlew` wrapper

### 1. Start infrastructure

```bash
cd infra
docker compose up -d
```

### 2. Verify containers

```bash
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
```

Expected output:

```
NAMES                    STATUS                   PORTS
vaultstream-grafana      Up (healthy)             0.0.0.0:3000->3000/tcp
vaultstream-prometheus   Up (healthy)             0.0.0.0:9090->9090/tcp
vaultstream-kafka        Up (healthy)             0.0.0.0:9092->9092/tcp
vaultstream-postgres     Up (healthy)             0.0.0.0:5432->5432/tcp
vaultstream-redis        Up (healthy)             0.0.0.0:6379->6379/tcp
```

### 3. Run the API gateway

```bash
# from the project root
./gradlew :api-gateway:bootRun
```

Starts on **http://localhost:8080**.

### 4. Run a ledger node (separate terminal)

```bash
./gradlew :ledger-node:bootRun
```

Starts on **http://localhost:8081**, gRPC on **:9090**. The node begins as a RAFT follower and starts an election timer immediately.

### 5. Submit a payment

```bash
curl -X POST http://localhost:8080/api/v1/payments \
  -H "Content-Type: application/json" \
  -d '{
    "merchantId":     "merchant-001",
    "amount":         "149.99",
    "currency":       "USD",
    "idempotencyKey": "txn-20240101-001"
  }'
```

Expected response (`HTTP 202 Accepted`):

```json
{
  "transactionId": "c7f3a1d2-...",
  "status": "PENDING",
  "merchantId": "merchant-001",
  "amount": 149.99,
  "timestamp": "2024-01-01T10:00:00Z"
}
```

### 6. Verify idempotency

Re-submit the exact same request with the same `idempotencyKey`:

```bash
curl -X POST http://localhost:8080/api/v1/payments \
  -H "Content-Type: application/json" \
  -d '{
    "merchantId":     "merchant-001",
    "amount":         "149.99",
    "currency":       "USD",
    "idempotencyKey": "txn-20240101-001"
  }'
```

The gateway returns `HTTP 200 OK` with the cached response — no duplicate processing, no second Kafka message.

### 7. Open observability UIs

| UI | URL | Credentials |
|---|---|---|
| Grafana dashboard | http://localhost:3000 | `admin` / `vaultstream` |
| Prometheus targets | http://localhost:9090/targets | — |
| API gateway metrics | http://localhost:8080/actuator/prometheus | — |
| Ledger node metrics | http://localhost:8081/actuator/prometheus | — |

The Grafana dashboard auto-provisions with panels for payment throughput (by status), duplicate rate, circuit breaker state, JVM memory, and Kafka producer send rate.

---

## Failure injection

Two scripts in [`scripts/`](scripts/) automate failure scenarios against a running local stack.

### `scripts/failure-injection.sh`

Runs four sequential tests and reports pass/fail for each:

| Test | What it does |
|---|---|
| Baseline | Submits 5 payments and asserts all return HTTP 202 |
| Idempotency | Submits the same payment twice; asserts first=202, second=200 |
| Redis failure | Stops Redis, submits a payment (expects 202), restarts Redis, verifies recovery |
| Circuit breaker | Stops Kafka, submits a payment (circuit opens → fallback → expects 202), restarts Kafka |

```bash
./scripts/failure-injection.sh
```

### `scripts/load-test.sh`

Submits 100 sequential payments with unique idempotency keys, tracks HTTP 202 vs other codes, and prints throughput.

```bash
./scripts/load-test.sh
```

Sample output:

```
Total payments:   100
HTTP 202 (OK):    100
Other codes:      0

Total time:       8 s
Throughput:       12 payments/s

Check Prometheus metrics:
  http://localhost:8080/actuator/prometheus
```

---

## Test coverage

```bash
./gradlew test          # run all modules
./gradlew :api-gateway:test
./gradlew :ledger-node:test
```

| Module | Tests | What is covered |
|---|---|---|
| `api-gateway` | 5 | `IdempotencyService` (3): duplicate detection, new key, Redis TTL format; `PaymentController` (2): submitted counter + timer on new payment, duplicate counter only on cache hit |
| `ledger-node` | 11 | `RaftState` (5): follower/candidate/leader transitions, vote granting, log currency rule §5.4.1; `RaftGrpcServer` (2): lower-term vote rejection, heartbeat acceptance + timer reset; `PaymentPersistenceService` (4): commit to Postgres + Redis, cache hit short-circuits DB, cache miss falls back and re-caches, markFailed evicts from Redis |

All tests run without Docker — external dependencies (Redis, Postgres, Kafka) are mocked at the service boundary with Mockito strict stubs.

---

## Project structure

```
VaultStream/
├── api-gateway/
│   └── src/
│       ├── main/java/com/vaultstream/apigateway/
│       │   ├── client/
│       │   │   ├── LedgerClient.java              # RestClient + @CircuitBreaker + @Retry
│       │   │   └── LedgerUnavailableException.java
│       │   ├── config/
│       │   │   └── MetricsConfig.java             # Micrometer Counter/Timer beans
│       │   ├── controller/
│       │   │   ├── PaymentController.java         # POST /api/v1/payments
│       │   │   └── GlobalExceptionHandler.java    # 400 on validation failure
│       │   ├── dto/
│       │   │   ├── PaymentRequest.java
│       │   │   └── PaymentResponse.java
│       │   └── service/
│       │       ├── IdempotencyService.java        # Redis deduplication, 24 h TTL
│       │       └── KafkaProducerService.java      # publishes to payment.submitted
│       └── test/java/com/vaultstream/apigateway/
│           ├── controller/PaymentControllerTest.java
│           └── service/IdempotencyServiceTest.java
│
├── ledger-node/
│   └── src/
│       ├── main/
│       │   ├── java/com/vaultstream/ledgernode/
│       │   │   ├── config/
│       │   │   │   └── RaftProperties.java        # @ConfigurationProperties for RAFT tuning
│       │   │   ├── grpc/
│       │   │   │   ├── RaftGrpcServer.java        # RequestVote + AppendEntries RPC impl
│       │   │   │   └── RaftGrpcClient.java        # outbound stubs, 200 ms deadline
│       │   │   ├── model/
│       │   │   │   ├── Payment.java               # JPA entity with @PrePersist / @PreUpdate
│       │   │   │   └── CommittedPaymentRecord.java# record for deserialising RAFT log commands
│       │   │   ├── raft/
│       │   │   │   ├── RaftCoordinator.java       # election, replication, heartbeat scheduler
│       │   │   │   ├── RaftState.java             # AtomicLong/AtomicReference node state
│       │   │   │   ├── RaftLog.java               # in-memory log, 1-based indexing
│       │   │   │   ├── ElectionTimer.java         # randomised timeout, @Lazy breaks cycle
│       │   │   │   ├── LogEntry.java
│       │   │   │   └── RaftRole.java              # FOLLOWER · CANDIDATE · LEADER
│       │   │   ├── repository/
│       │   │   │   └── PaymentRepository.java     # JPA + findByIdempotencyKey
│       │   │   └── service/
│       │   │       └── PaymentPersistenceService.java  # cache-aside: Redis → Postgres
│       │   └── proto/
│       │       └── raft.proto                     # RaftService: RequestVote + AppendEntries
│       ├── resources/
│       │   ├── application.yml
│       │   └── db/migration/
│       │       └── V1__create_payments.sql        # Flyway baseline migration
│       └── test/java/com/vaultstream/ledgernode/
│           ├── grpc/RaftGrpcServerTest.java
│           ├── raft/RaftStateTest.java
│           └── service/PaymentPersistenceServiceTest.java
│
├── common/                                        # shared module (DTOs, utilities)
│
├── infra/
│   ├── docker-compose.yml                         # Kafka · Postgres · Redis · Prometheus · Grafana
│   ├── prometheus.yml                             # scrape configs for :8080 and :8081
│   └── grafana/
│       ├── provisioning/
│       │   ├── datasources/prometheus.yml         # auto-provisions Prometheus datasource
│       │   └── dashboards/dashboard.yml           # file-based dashboard provider
│       └── dashboards/
│           └── vaultstream.json                   # 5-panel Grafana dashboard
│
├── scripts/
│   ├── failure-injection.sh                       # 4 automated failure tests
│   └── load-test.sh                               # 100-payment burst + throughput report
│
├── build.gradle                                   # root Gradle config (BOM, shared deps)
├── settings.gradle                                # module declarations
└── README.md
```
