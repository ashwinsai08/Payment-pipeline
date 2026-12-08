# Payment-pipeline

An event-driven payment processing pipeline built with **NestJS**, **KafkaJS**, **TypeORM (PostgreSQL)**, **Prometheus & Grafana**, **Docker Compose**, and **Kubernetes + KEDA**.

Payments flow asynchronously through Kafka (`payment.initiated` → `payment.authorized` → `payment.settled` or `payment.failed`) with production failure-handling patterns:

- **Partitioning by `accountId`**: Events for an account share the same Kafka partition key, preserving per-account ordering while consumers scale horizontally across partitions.
- **Idempotent Consumers**: Transactional deduplication using `processed_events (consumer_group, event_id)` (`INSERT ... ON CONFLICT DO NOTHING`) ensures redeliveries never double-authorize or double-settle.
- **Transactional Outbox + Relay**: Payment writes and outbox records commit in one PostgreSQL transaction; `OutboxRelayService` polls with `FOR UPDATE SKIP LOCKED` and publishes batches to Kafka.
- **Retry Topics, Exponential Backoff, DLQ & Replay**: Transient failures route across `payment.retry.5s` → `payment.retry.30s` → `payment.retry.2m` before landing in `payment.dlq` / `dlq_events`, with `POST /dlq/:id/replay` and `POST /dlq/replay`.
- **Signed Webhook Dispatcher**: Delivers `payment.settled` and `payment.failed` events with HMAC-SHA256 signatures (`X-Webhook-Signature: t=<ts>,v1=<hex>`), delivery tracking, and automatic retries.
- **Consumer Lag Monitoring & Autoscaling**: Exposes `/metrics` for Prometheus, includes a pre-provisioned Grafana dashboard, and ships Kubernetes + KEDA `ScaledObject` manifests for lag-based autoscaling.

---

## Architecture

```text
POST /payments (Idempotency-Key, accountId)
   │
   ▼  [Single PostgreSQL Transaction]
payments + outbox_events (PENDING)
   │
   ▼  [OutboxRelayService: FOR UPDATE SKIP LOCKED]
Kafka (key = accountId, 3 partitions)
   ├──▶ payment.initiated  ──▶ AuthorizationConsumer (idempotent)
   │                              ├── success ──▶ outbox ──▶ payment.authorized ──▶ SettlementConsumer ──▶ payment.settled
   │                              ├── permanent ─▶ outbox ──▶ payment.failed
   │                              └── transient ─▶ payment.retry.5s ─▶ .30s ─▶ .2m ─▶ payment.dlq ─▶ POST /dlq/:id/replay
   │
   └──▶ payment.settled / payment.failed ──▶ WebhookDispatcherConsumer (HMAC-SHA256 + retries)
```

---

## Project Structure

```text
Payment-pipeline/
├── src/
│   ├── config/configuration.ts           # Env configuration & role selection (all|api|relay|consumers|webhook)
│   ├── events/contracts.ts               # Kafka topics, consumer groups, retry headers, typed envelopes
│   ├── database/entities/                # Payment, OutboxEvent, ProcessedEvent, DlqEvent, WebhookEndpoint, WebhookDelivery
│   ├── kafka/kafka.service.ts            # KafkaJS producer, admin topic provisioning, lag collector
│   ├── observability/                    # prom-client /metrics & /health endpoints
│   ├── outbox/outbox-relay.service.ts    # FOR UPDATE SKIP LOCKED relay worker
│   ├── payments/                         # POST /payments, GET /payments, GET /payments/:id
│   ├── pipeline/                         # Idempotency, RetryRouter, Auth/Settlement/Retry/DLQ consumers & replay API
│   └── webhooks/                         # HMAC-SHA256 signer, WebhookDispatcherConsumer, mock receiver
├── observability/
│   ├── prometheus.yml
│   └── grafana/                          # Pre-provisioned datasource & Payment Pipeline dashboard
├── k8s/                                  # Namespace, Postgres, Kafka, role deployments, KEDA ScaledObject
├── scripts/load-test.ts                  # Burst traffic generator for lag & scaling demos
├── test/
│   ├── unit/                             # Unit tests (Jest)
│   └── integration/                      # E2E integration tests against Postgres + Kafka
├── Dockerfile
└── docker-compose.yml
```

---

## Running Locally with Docker Compose

1. Start the full stack (PostgreSQL, Kafka KRaft, API, Relay, Consumers, Webhook Dispatcher, Kafka Exporter, Prometheus, Grafana):

   ```bash
   docker compose up --build -d
   ```

2. Check service URLs:
   - **API**: `http://localhost:3000` (`GET /health`, `GET /metrics`)
   - **Prometheus**: `http://localhost:9090`
   - **Grafana**: `http://localhost:3001` (login: `admin` / `admin`, dashboard: *Payment Pipeline — Kafka Lag & Throughput*)

---

## API Walkthrough

### 1. Create a Payment (Idempotent + Outbox)
```bash
curl -s -X POST http://localhost:3000/payments \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-1001" \
  -d '{"accountId":"acct_1","amount":4999,"currency":"INR"}' | jq
```
Check status (`INITIATED` → `AUTHORIZED` → `SETTLED`):
```bash
curl -s http://localhost:3000/payments/<PAYMENT_ID> | jq
```

### 2. Trigger Retry Topics → DLQ → Replay
```bash
curl -s -X POST http://localhost:3000/payments \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-fail-1" \
  -d '{"accountId":"acct_2","amount":1999,"currency":"INR","simulateFailure":"transient"}' | jq
```
After backoff retries exhaust into `payment.dlq`, inspect and replay:
```bash
curl -s http://localhost:3000/dlq | jq
curl -s -X POST http://localhost:3000/dlq/<DLQ_ID>/replay \
  -H "Content-Type: application/json" \
  -d '{"clearSimulatedFailure":true}' | jq
```

### 3. Register & Verify Signed Webhooks
Register the built-in mock receiver:
```bash
curl -s -X POST http://localhost:3000/webhooks/endpoints \
  -H "Content-Type: application/json" \
  -d '{"url":"http://api:3000/webhooks/mock-receiver"}' | jq
```
Inspect delivery attempts:
```bash
curl -s http://localhost:3000/webhooks/deliveries | jq
```

---

## Consumer Lag & Autoscaling Demo

### Docker Compose Horizontal Scaling
```bash
# Generate burst load across 6 accounts
LOAD_COUNT=300 CONCURRENCY=20 npm run load-test

# Scale consumers to match the 3 Kafka partitions
docker compose up -d --scale consumers=3
```

### Kubernetes + KEDA
Apply the manifests in [k8s/](file:///Users/ashwin/documents/projects/Payment-pipeline/k8s):
```bash
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/postgres.yaml -f k8s/kafka.yaml
kubectl apply -f k8s/app-deployments.yaml
kubectl apply -f k8s/keda-scaledobject.yaml
```

---

## Development & Tests

```bash
npm install
npm run typecheck
npm run build
npm test
```

Run integration tests (requires running PostgreSQL + Kafka, e.g. `docker compose up -d postgres kafka`):
```bash
npm run test:integration
```
