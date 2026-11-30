# PulseQueue — Distributed Rate-Limited Webhook & Job Processing Engine

**Stack:** Node.js · TypeScript · Express.js · Redis (Atomic Lua) · PostgreSQL · React

PulseQueue is a fault-tolerant asynchronous task queue and webhook delivery service featuring **idempotency keys**, **exponential backoff retries**, **Dead-Letter Queue (DLQ)** recovery, **atomic Redis Lua sliding-window rate limiting**, and a **TypeScript monitoring dashboard** with real-time queue depth, delivery latency percentiles (`p50`, `p95`, `p99`), and **one-click payload replay**.

---

## Architecture

```text
TypeScript React Dashboard (:5174)
        │
        ▼
Express.js API & Worker Pool (:4000)
   ├── Sliding-Window Rate Limiter ──▶ Redis Lua (`slidingWindowRateLimit.lua`) / In-Memory Fallback
   ├── Idempotency & Job Queue     ──▶ PostgreSQL (`FOR UPDATE SKIP LOCKED`) / Local Persistent Store
   ├── Async Delivery Worker       ──▶ Exponential Backoff + Jitter ──▶ DLQ on Max Attempts
   └── Built-in Mock Receiver      ──▶ Configurable failure rate for live chaos & replay testing
```

---

## Quick Start (Local Mode — Zero External Dependencies)

### 1. Backend
```bash
cd backend
npm install
npm run dev
```

### 2. Frontend
```bash
cd frontend
npm install
npm run dev
```
Open **http://localhost:5174** in your browser.

---

## Production Mode (Docker Compose: PostgreSQL + Redis)

```bash
cp .env.example .env
docker compose up --build
```

---

## Running Tests

```bash
cd backend
npm test
```
