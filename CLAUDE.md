# EDOP — Claude Code Context File

## Project Overview
Enterprise Distributed Order Pipeline — a microservices-based order processing system.
NO DOCKER. All services run natively on Windows.
Project path: C:\Users\aasir\OneDrive\Desktop\Quantumronics\PKI Task 3

## Tech Stack
- Frontend: React (Vite + Functional Components)
- Backend: Node.js + Express (one process per service)
- Database: PostgreSQL (pg library, NOT an ORM)
- Messaging: Apache Kafka (kafkajs library)
- Cache: Redis / Memurai (ioredis library)
- Search: Elasticsearch (@elastic/elasticsearch library)
- Metrics: prom-client library for Prometheus scraping
- Auth: jsonwebtoken library for JWT

## Infrastructure (Windows Native)
- PostgreSQL: localhost:5432, user=postgres, password=root, database=edop
- Redis (Memurai): localhost:6379
- Kafka: localhost:9092 (KRaft mode, no ZooKeeper)
- Elasticsearch: localhost:9200 (security disabled)
- Prometheus: C:\prometheus\prometheus.exe
- Grafana: localhost:3000

## Services and Ports
- API Gateway:          http://localhost:3100
- Order Service:        http://localhost:3001
- Inventory Service:    http://localhost:3002
- Payment Service:      http://localhost:3003
- Notification Service: http://localhost:3004
- Search Service:       http://localhost:3005
- Frontend (Vite):      http://localhost:5173

## Kafka Topics
- order.created
- order.inventory.reserved
- order.payment.success
- order.payment.failed
- order.inventory.rollback
- order.fulfilled
- order.cancelled

## Coding Standards
- EVERY function must have a JSDoc comment explaining what it does
- EVERY file must have a top-of-file comment explaining its purpose
- Use async/await (no raw .then() chains)
- Use environment variables for ALL config (never hardcode values)
- All DB queries use parameterized statements (no string interpolation)
- Error responses always return JSON: { error: "message" }
- All services expose GET /health endpoint
- All services expose GET /metrics endpoint (Prometheus format)

## Folder Structure Per Service
  src/index.js        - entry point
  src/config/         - env config
  src/db/             - database connection and migrations
  src/models/         - database query functions
  src/controllers/    - business logic
  src/routes/         - Express route definitions
  src/consumers/      - Kafka consumer logic
  src/producers/      - Kafka producer logic
  src/metrics/        - Prometheus metrics setup

## Event Flow (Saga Pattern)
1. User -> API Gateway -> Order Service -> publishes order.created
2. Inventory Service consumes order.created -> reserves stock -> publishes order.inventory.reserved
3. Payment Service consumes order.inventory.reserved -> attempts payment:
   - SUCCESS -> publishes order.payment.success -> order.fulfilled
   - FAILURE (after retries) -> publishes order.payment.failed + order.inventory.rollback
4. Inventory Service consumes order.inventory.rollback -> restores stock
5. Order Service consumes all terminal events -> updates order status in DB
6. Notification Service consumes terminal events -> dispatches notifications