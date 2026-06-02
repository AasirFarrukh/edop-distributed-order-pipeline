<!-- docs/setup-guide.md
     Step-by-step guide for setting up the EDOP development environment on Windows.
     Covers all required infrastructure (PostgreSQL, Kafka KRaft, Redis/Memurai,
     Elasticsearch, Prometheus, Grafana) and instructions for running each
     microservice natively — no Docker required. -->

# EDOP Setup Guide

## Prerequisites

- Node.js 20 LTS or later
- PostgreSQL 16 (`localhost:5432`, user `postgres`, password `root`, database `edop`)
- Apache Kafka 3.x in KRaft mode (`localhost:9092`) — no ZooKeeper
- Memurai (Redis-compatible, `localhost:6379`)
- Elasticsearch 8.x with security disabled (`localhost:9200`)
- Prometheus (`C:\prometheus\prometheus.exe`)
- Grafana (`localhost:3000`)

---

## 1. PostgreSQL

1. Install PostgreSQL and ensure the `postgres` superuser password is set to `root`.
2. Create the application database:
   ```sql
   CREATE DATABASE edop;
   ```

---

## 2. Apache Kafka (KRaft mode)

1. Download Kafka 3.x and extract to `C:\kafka`.
2. Format the storage directory (one-time):
   ```
   .\bin\windows\kafka-storage.bat format -t <uuid> -c .\config\kraft\server.properties
   ```
3. Start the broker:
   ```
   .\bin\windows\kafka-server-start.bat .\config\kraft\server.properties
   ```

---

## 3. Redis / Memurai

1. Install Memurai and start the service — it listens on `localhost:6379` by default.

---

## 4. Elasticsearch

1. Download Elasticsearch 8.x and extract.
2. In `config/elasticsearch.yml` set `xpack.security.enabled: false`.
3. Start: `.\bin\elasticsearch.bat`

---

## 5. Prometheus

1. Place `observability/prometheus/prometheus.yml` at `C:\prometheus\prometheus.yml`.
2. Start: `C:\prometheus\prometheus.exe --config.file=C:\prometheus\prometheus.yml`

---

## 6. Grafana

1. Install Grafana and start the service — available at `localhost:3000`.
2. Add Prometheus as a data source (`http://localhost:9090`).
3. Import dashboards from `observability/grafana/dashboards/`.

---

## 7. Running the Services

For each service, from its directory:

```bash
cp .env.example .env   # fill in any non-default values
npm install
npm run dev
```

Start order: `api-gateway` can start any time; all others should start after Kafka and PostgreSQL are ready.

| Service              | Port |
|----------------------|------|
| api-gateway          | 3100 |
| order-service        | 3001 |
| inventory-service    | 3002 |
| payment-service      | 3003 |
| notification-service | 3004 |
| search-service       | 3005 |
| frontend (Vite)      | 5173 |

---

## 8. Frontend

```bash
cd frontend
npm install
npm run dev
```

The Vite dev server proxies API calls to the API Gateway at `localhost:3100`.
