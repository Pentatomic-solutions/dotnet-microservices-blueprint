# Pentatomic .NET Microservices Blueprint

A complete, runnable, multi-service **.NET microservices reference architecture** built by [Pentatomic Solutions](https://pentatomicsolutions.in/services/dotnet-development-services/). It demonstrates bounded-context service design with **5 cooperating services**, **database-per-service isolation**, **YARP API Gateway**, **Transactional Outbox**, **Idempotent Consumers**, **compensating stock release**, **OpenTelemetry tracing**, and a **Docker Compose** stack with 3 isolated PostgreSQL databases, RabbitMQ, and Jaeger.

> **Version Hygiene:** This repository uses **Central Package Management** (`Directory.Packages.props`), a single `<TargetFramework>` in `Directory.Build.props`, and a parameterized `DOTNET_VERSION` build argument in `Dockerfile`. It defaults to the current **Long-Term Support (LTS)** release and can be upgraded to any newer LTS/STS release in one place.

---

## Architecture Overview

```mermaid
flowchart LR
  Client([Client / curl]) --> GW["YARP API Gateway<br/>(:8080, Rate Limit, Correlation ID)"]
  GW --> Orders["Orders API<br/>(orders_db)"]
  GW --> Inventory["Inventory API<br/>(inventory_db)"]
  GW --> Payments["Payments API<br/>(payments_db)"]

  Orders -. "Sync HTTP Lookup<br/>(authoritative price)" .-> Inventory
  Orders --> MQ(("RabbitMQ<br/>Topic Exchange + DLQ"))
  Inventory --> MQ
  Payments --> MQ
  MQ --> Inventory
  MQ --> Payments
  MQ --> Orders
  MQ --> Notif["Notifications Worker<br/>(stateless event consumer)"]

  GW -. OTLP .-> Jaeger["Jaeger Tracing (:16686)"]
  Orders -. OTLP .-> Jaeger
  Inventory -. OTLP .-> Jaeger
  Payments -. OTLP .-> Jaeger
  Notif -. OTLP .-> Jaeger
```

### Services in This Repository

| Project | Role | Persistence | Key Patterns |
| :--- | :--- | :--- | :--- |
| `Pentatomic.Gateway` | Edge API Gateway | Stateless | YARP Reverse Proxy, fixed-window rate limiting, `X-Correlation-Id` |
| `Pentatomic.Orders.Api` | Order intake & status lifecycle | `orders_db` | `Idempotency-Key` + SHA-256 payload check, sync HTTP price check, atomic Outbox, keyset cursor pagination |
| `Pentatomic.Inventory.Api` | Catalog & stock reservation | `inventory_db` | Optimistic concurrency (`RowVersion`), idempotent reservation, compensating stock release on payment failure |
| `Pentatomic.Payments.Api` | Payment authorization | `payments_db` | Configurable auto-approval limit (`MaxAutoApproveAmount`), atomic Outbox (`Authorized` / `Declined`) |
| `Pentatomic.Notifications.Worker` | Async customer notifications | Stateless | Event-driven fan-out subscriber with duplicate-event guard |
| `Pentatomic.BuildingBlocks` | Shared minimal contracts | — | Integration events, `OutboxMessage`, `ProcessedMessage`, `IdempotencyRecord`, RabbitMQ v7 bus + DLX/DLQ, OpenTelemetry |

---

## Option 1: Run Automated Tests (No Docker Required)

```bash
git clone https://github.com/Pentatomic-solutions/dotnet-microservices-blueprint.git
cd dotnet-microservices-blueprint
dotnet test tests/Pentatomic.Microservices.Tests/Pentatomic.Microservices.Tests.csproj
```

Tests run all 4 business services end-to-end against isolated in-memory SQLite databases and verify:
1. **Happy Path:** Order created (`202 Pending`) → Stock reserved → Payment authorized → Order `Confirmed` → Notification sent.
2. **Compensating Rollback:** Payment decline (`> $5,000`) → Inventory automatically releases reserved stock → Order `Rejected` → Decline notification sent.
3. **Insufficient Stock:** Rejected before charging Payments.
4. **Idempotency-Key:** Exact replay returns cached response; mismatched payload returns `409 Conflict`.
5. **Duplicate Event Delivery:** Redelivering `orders.submitted.v1` never double-reserves stock.
6. **Out-of-Order Failure Tombstone:** `payments.failed.v1` arriving before `orders.submitted.v1` blocks late stock reservation.
7. **Price Version Drift Guard:** Optional `Inventory:RejectOnPriceChange=true` rejects reservations when catalog price changes after order intake.
8. **Fail-Closed Tenant Isolation:** Missing tenant identity returns `401 Unauthorized` (zero `"default"` production fallback).
9. **Keyset Cursor Pagination:** Stable, non-overlapping cursor pages (`items`, `nextCursor`, `hasMore`).

> **Reliability Note:** Outbox + Inbox provides **effectively-once business effects** over **at-least-once** message delivery — not guaranteed exactly-once network transport. UUIDv7 gives timestamp locality for B-tree insert performance, not strict cross-node FIFO ordering.

## Table Retention / TTL Cleanup

Schedule periodic batched cleanup jobs so reliability tables stay bounded:
```sql
DELETE FROM "OutboxMessages"     WHERE "PublishedAtUtc" IS NOT NULL AND "PublishedAtUtc" < NOW() - INTERVAL '7 days';
DELETE FROM "ProcessedMessages"  WHERE "ProcessedAtUtc" < NOW() - INTERVAL '30 days';
DELETE FROM "IdempotencyRecords" WHERE "CreatedAtUtc"   < NOW() - INTERVAL '7 days';
```

---

## Option 2: Run Full Distributed Stack with Docker Compose

```bash
docker compose up --build
```

Endpoints once healthy:
- **API Gateway:** `http://localhost:8080`
- **RabbitMQ Management UI:** `http://localhost:15672` (`pentatomic` / `pentatomic_dev`)
- **Jaeger Distributed Tracing UI:** `http://localhost:16686`

### Walkthrough: Try Happy Path & Compensating Failure

**1. Check seeded catalog items:**
```bash
curl -s http://localhost:8080/api/inventory/items | jq
```

**2. Submit a valid order (triggers `Confirmed`):**
```bash
curl -i -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-order-001" \
  -H "X-Tenant-Id: acme" \
  -d '{"customerEmail":"cto@acme.io","sku":"CLOUD-GATEWAY-PRO","quantity":2}'
```
Poll the returned `Location` header (`/api/orders/{id}`) after 1–2 seconds — status transitions from `Pending` → `Confirmed`. Re-send the exact same request with `demo-order-001` to see `X-Idempotency-Replayed: true`.

**3. Trigger a payment decline & automatic stock compensation (`> 5000.00`):**
```bash
curl -i -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-decline-001" \
  -H "X-Tenant-Id: acme" \
  -d '{"customerEmail":"finance@acme.io","sku":"HIGH-VALUE-APPLIANCE","quantity":1}'
```
Observe: `Inventory` temporarily reserves 1 unit, `Payments` declines (`$12,000 > $5,000` limit), `Inventory` releases the unit back to `availableQuantity: 5`, and `Orders` transitions to `Rejected`. Open **Jaeger** (`http://localhost:16686`) to inspect the correlated trace.

---

## Deploying to AWS

See [infra/aws-mapping.md](infra/aws-mapping.md) for the 1:1 mapping from local Docker Compose components to managed AWS services (API Gateway/ALB + ECS/EKS, Amazon RDS for PostgreSQL, SNS/EventBridge + SQS FIFO + DLQ, ADOT + Grafana Tempo/Mimir/Loki).

---

## Upgrading the .NET Version

1. Update `<TargetFramework>` in `Directory.Build.props`.
2. Update package versions in `Directory.Packages.props`.
3. Pass `--build-arg DOTNET_VERSION=<latest>` when building Docker images.

## License

MIT — © 2026 [Pentatomic Solutions](https://pentatomicsolutions.in).
