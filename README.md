# EDOP — Enterprise Distributed Order Pipeline

A fault-tolerant, event-driven microservices system for processing e-commerce orders at scale.

---

## Tech Stack

| Technology | Version |
|---|---|
| Node.js + Express | v24 |
| Apache Kafka (KRaft mode) | 4.3.0 |
| PostgreSQL | 17.9 |
| Redis (Memurai LTS) | LTS |
| Elasticsearch | 9.4.2 |
| Prometheus | 3.12.0 |
| Grafana | 13.0.1 |
| React + Vite | React 18 |

---

## What It Does

EDOP is a distributed order processing backend that coordinates multiple independent microservices through asynchronous Kafka events. When a customer places an order, the system runs a choreography-based Saga that reserves inventory, attempts payment, and confirms fulfilment — all without tight coupling between services. If payment fails after retries, the Saga automatically rolls back the inventory reservation, ensuring data consistency across service boundaries. Each service owns its own slice of the PostgreSQL database and communicates exclusively via Kafka topics, making individual services independently deployable and scalable. The system exposes Prometheus metrics on every service and ships a Grafana dashboard for real-time observability.

---

## Architecture

| Service | Port | Description |
|---|---|---|
| API Gateway | 3100 | Single entry point — authenticates JWT tokens and proxies requests to downstream services |
| Order Service | 3001 | Creates and tracks orders; updates order status as Saga events arrive |
| Inventory Service | 3002 | Manages product stock with optimistic locking; handles reservations and rollbacks |
| Payment Service | 3003 | Processes payments with exponential-backoff retries; publishes success or failure events |
| Notification Service | 3004 | Consumes terminal Saga events and dispatches customer notifications |
| Search Service | 3005 | Indexes products in Elasticsearch and serves fuzzy product-search queries |
| Frontend (Vite) | 5173 | React SPA for browsing products, placing orders, and viewing order status |

---

## Kafka Topics

| Topic | Published By |
|---|---|
| `order.created` | Order Service |
| `order.inventory.reserved` | Inventory Service |
| `order.payment.success` | Payment Service |
| `order.payment.failed` | Payment Service |
| `order.inventory.rollback` | Payment Service |
| `order.fulfilled` | Order Service |
| `order.cancelled` | Order Service |

---

## Project Structure

```
PKI Task 3/
├── api-gateway/          # JWT auth + reverse proxy
├── order-service/        # Order creation and status tracking
├── inventory-service/    # Stock management and reservations
├── payment-service/      # Payment processing with retry logic
├── notification-service/ # Customer notification dispatcher
├── search-service/       # Elasticsearch product search
├── frontend/             # React + Vite SPA
├── shared/               # Shared utilities and constants
├── scripts/              # Maintenance and reconciliation scripts
├── observability/        # Prometheus and Grafana config
├── docs/                 # ADRs and technical documentation
└── package.json          # Root-level dependencies
```

---

## Prerequisites

Ensure the following are installed and running before starting any service:

- **Node.js** v24+
- **PostgreSQL** 17.9 — listening on `localhost:5432` (user: `postgres`, password: `root`, database: `edop`)
- **Apache Kafka** 4.3.0 — KRaft mode (no ZooKeeper), broker on `localhost:9092`
- **Memurai** (Redis-compatible, Windows LTS) — listening on `localhost:6379`
- **Elasticsearch** 9.4.2 — security disabled, listening on `localhost:9200`
- **Prometheus** 3.12.0 — binary at `C:\prometheus\prometheus.exe`
- **Grafana** 13.0.1 — listening on `localhost:3000`

---

## Getting Started

### 1. Start Kafka

```powershell
# From your Kafka installation directory
.\bin\windows\kafka-server-start.bat .\config\kraft\server.properties
```

### 2. Start Elasticsearch

```powershell
# From your Elasticsearch installation directory
.\bin\elasticsearch.bat
```

### 3. Run Database Migrations

```powershell
# Run migrations for each service
node order-service/src/db/migrate.js
node inventory-service/src/db/migrate.js
node payment-service/src/db/migrate.js
node notification-service/src/db/migrate.js
node search-service/src/db/migrate.js
```

### 4. Start Each Service

Open a separate terminal for each service:

```powershell
node api-gateway/src/index.js
node order-service/src/index.js
node inventory-service/src/index.js
node payment-service/src/index.js
node notification-service/src/index.js
node search-service/src/index.js
```

### 5. Start the Frontend

```powershell
cd frontend
npm run dev
```

The app will be available at **http://localhost:5173**.

---

## API Endpoints

All requests go through the API Gateway at `http://localhost:3100`. Most endpoints require a `Authorization: Bearer <token>` header.

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/auth/login` | Authenticate and receive a JWT |
| `POST` | `/auth/register` | Create a new user account |
| `GET` | `/orders` | List orders for the authenticated user |
| `POST` | `/orders` | Place a new order |
| `GET` | `/orders/:id` | Get order details and current status |
| `GET` | `/inventory` | List all products and stock levels |
| `GET` | `/search?q=term` | Fuzzy product search via Elasticsearch |
| `GET` | `/health` | Gateway health check |

---

## Key Features

- **Saga pattern with automatic rollback** — choreography-based distributed transaction; failed payments trigger inventory restoration without a central coordinator
- **Optimistic locking for inventory** — version-stamped stock updates prevent overselling under concurrent load
- **Exponential backoff payment retries** — transient payment failures are retried with increasing delays before the Saga is aborted
- **Redis stock cache** — frequently read stock levels are cached in Memurai to offload PostgreSQL
- **Elasticsearch fuzzy search** — product search tolerates typos and partial matches via Elasticsearch full-text indexing
- **Prometheus + Grafana observability** — every service exposes a `/metrics` endpoint; Grafana dashboards visualise order throughput, latency, and error rates in real time
- **Daily data reconciliation script** — a scheduled script cross-checks order, inventory, and payment records to detect and surface any data drift between services

---

## Running the Reconciliation Script

```powershell
node scripts/reconciliation.js
```

Run this daily (or on demand) to detect inconsistencies between service databases — for example, orders marked as fulfilled but inventory never decremented.

---

## Architectural Decisions

See [`docs/ADR.md`](docs/ADR.md) for the five architectural decision records covering:

1. **Kafka vs RabbitMQ** — why Kafka was chosen for event streaming
2. **Saga pattern** — choreography over orchestration for distributed transactions
3. **Optimistic locking** — chosen over pessimistic locks for inventory concurrency
4. **Redis dual-use** — single cache layer serving both stock levels and session data
5. **Raw SQL over ORM** — parameterised `pg` queries instead of an abstraction layer
