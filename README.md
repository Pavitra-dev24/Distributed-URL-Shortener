# Distributed URL Shortener

Distributed URL shortening system built across 5 microservices, demonstrating consistent hashing for sharded storage, Redis Streams event pipeline with dead-letter queue, cache-aside reads, and async shard replication, deployed with Docker Compose and Prometheus/Grafana observability.

---

## Architecture

```
                        ┌──────────────────┐
                        │   API Gateway    │  :8000
                        │  retry + routing │
                        └───────┬──────────┘
                                │
              ┌─────────────────┼──────────────────┐
              │                                    │
    ┌─────────▼─────────┐              ┌───────────▼──────────┐
    │  Shortener Service │  :8001       │  Redirect Service    │  :8002
    │  consistent hash   │              │  cache-aside pattern │
    │  Base62 encoding   │              │  Redis → Shard       │
    └──────┬─────────────┘              └──────────────────────┘
           │
     consistent hash ring
     routes by short code
           │
     ┌─────┴──────┐
     │            │
 ┌───▼───┐   ┌────▼──┐
 │Shard 0│   │Shard 1│   SQLite (WAL mode), idempotent writes
 │:8010  │   │:8010  │   primary + async secondary replication
 └───────┘   └───────┘
           │
     ┌─────▼──────────────┐
     │       Redis         │   shared cache + event stream
     │  cache + Streams    │
     └─────────────────────┘
           │  xreadgroup
     ┌─────▼──────────────┐
     │  Analytics Worker  │   consumer group, DLQ, retry
     └────────────────────┘
```

---

## Services

| Service | Port | Role |
|---|---|---|
| API Gateway | 8000 | Entry point, request routing, exponential backoff retries |
| Shortener | 8001 | URL creation, consistent hashing, shard routing |
| Redirect | 8002 | URL resolution with cache-aside (Redis → shard) |
| Storage Shard 0/1 | 8010 | SQLite nodes in WAL mode, idempotent upserts |
| Analytics Worker | — | Redis Streams consumer with dead-letter queue |
| Redis | 6379 | LRU cache + Streams message queue |
| Prometheus | 9090 | Metrics |
| Grafana | 3000 | Dashboards |

---

## Key Concepts

**Consistent Hashing**
Short codes are routed to storage shards using a hash ring with 100 virtual nodes per physical shard. When a node is added or removed, only `K/N` keys are remapped instead of a full redistribution.

**Sharded Storage with Replication**
Writes go to a primary shard synchronously. A secondary shard receives an async replica of every write, giving replication factor = 2. Reads fall back to the secondary if the primary is unavailable.

**Cache-Aside Pattern**
The redirect service reads from Redis first (L1), falling back to the authoritative shard (L2). On a shard hit, the result is written back to Redis for future reads.

**Redis Streams (Event Queue)**
Click and creation events are published to a Redis Stream. The analytics worker consumes them via a consumer group with explicit ACK. Events that fail processing after `MAX_RETRIES` are moved to a dead-letter queue (DLQ) stream.

**Eventual Consistency**
URL records are strongly consistent (cache is written before the response is returned). Click analytics are eventually consistent — the worker may lag the actual clicks by a few seconds, which is an accepted trade-off for throughput.

**Fault Tolerance**
- API Gateway retries downstream calls with exponential backoff
- Shortener falls over to the secondary shard on primary write failure
- SQLite WAL mode allows concurrent reads without blocking writes
- Analytics worker recovers from crashes using the Redis Streams pending entry list

---

## Tech Stack

| Layer | Technology |
|---|---|
| Services | Python 3.12, FastAPI |
| Cache / Queue | Redis 7 (LRU eviction + Streams) |
| Storage | SQLite (WAL mode, per shard) |
| Deployment | Docker, Docker Compose |
| Observability | Prometheus, Grafana |

---

## Quick Start

```bash
docker compose up -d

# Shorten a URL
curl -X POST http://localhost:8000/shorten \
  -H "Content-Type: application/json" \
  -d '{"url": "https://github.com"}'

# Follow the redirect
curl -L http://localhost:8000/r/<code>

# Grafana dashboards → http://localhost:3000  (admin / admin)
# Prometheus        → http://localhost:9090
```

---

## Resume Bullet Points

> **Distributed URL Shortener** | Python · Redis · SQLite · Docker  
> Designed and built a distributed URL shortening system across 5 microservices using a **consistent hashing ring** (100 virtual nodes/shard) to route writes to **sharded SQLite replicas** with async secondary replication and idempotent upserts.

> Built an **eventually consistent analytics pipeline** using **Redis Streams consumer groups** with at-least-once delivery, explicit ACK, and a **dead-letter queue** for events exceeding retry limits; click events are decoupled from the hot redirect path.

> Implemented a **cache-aside read path** (Redis → shard fallback), **exponential backoff retries** in the API gateway, and **SQLite WAL mode** for concurrent shard reads; deployed the full system with Docker Compose alongside Prometheus and Grafana for observability.
