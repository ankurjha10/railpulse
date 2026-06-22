# RailPulse — Intelligent Railway Time Tracking and Delay Prediction System

> **Software Architecture Blueprint** · v1.0  
> Written from the perspective of a Senior Software Architect.

---

## Table of Contents

1. [Problem Statement](#1-problem-statement)
2. [Core Features](#2-core-features)
3. [System Architecture](#3-system-architecture)
4. [Tech Stack](#4-tech-stack)
5. [Database Design](#5-database-design)
6. [API Design](#6-api-design)
7. [Redis Strategy](#7-redis-strategy)
8. [Kafka Architecture](#8-kafka-architecture)
9. [WebSocket Design](#9-websocket-design)
10. [Delay Prediction Engine](#10-delay-prediction-engine)
11. [Folder Structure](#11-folder-structure)
12. [Security Architecture](#12-security-architecture)
13. [Docker Deployment](#13-docker-deployment)
14. [Scalability Design](#14-scalability-design)
15. [Development Roadmap](#15-development-roadmap)
16. [Resume Impact](#16-resume-impact)
17. [Gap Analysis & Learning Roadmap](#17-gap-analysis--learning-roadmap)

---

## 1. Problem Statement

India's railway network carries **23 million passengers daily** across 68,000+ km of track, 7,500+ stations, and 13,000+ trains. The existing National Train Enquiry System (NTES) is reactive — it reports delays after they occur with no predictive intelligence, no proactive notifications, and no personalization.

### Pain Points

| Stakeholder | Problem |
|-------------|---------|
| Passenger | Waits on platform with no reliable ETA for delayed trains |
| Frequent Traveler | No way to subscribe to a train and receive automatic alerts |
| Station Authority | Cannot see incoming delay patterns to replan platform assignments |
| Railway Admin | No consolidated analytics on route performance or seasonal trends |
| Third-Party Developer | No structured API to build on top of |

### What RailPulse Solves

RailPulse combines **live train tracking**, **historical delay analytics**, **ML-powered delay prediction**, and **real-time push notifications** into one unified platform.

### Representative Use Cases

**Daily Commuter** — Rajesh commutes Mumbai–Pune every weekday. At 6:45 AM, before he leaves home, RailPulse's ML model detects heavy rainfall and historical patterns indicating a 73% probability of a 45+ minute delay on rainy Tuesdays. He receives a proactive push notification.

**Station Management** — Jaipur Junction has Platform 3 reserved for the 12958 Rajdhani, now running 90 minutes late. The station master receives an automated alert and reallocates the platform, reducing congestion.

**Analytics Reporting** — A railway official needs the 20 worst-performing trains in December. They open the analytics dashboard, filter by month and zone, and see a ranked delay heatmap — no SQL required.

---

## 2. Core Features

### 2.1 Train Search
- Full-text search by train name and number with fuzzy matching
- Filters by origin station, destination station, and train type
- Search results cached in Redis (5-minute TTL)

### 2.2 Live Train Status
- Current position between stations, last known station, and speed
- Delay status: On Time / Delayed / Cancelled
- Data served from Redis cache; sourced from a location ingestion pipeline

### 2.3 ETA Prediction for Upcoming Stations
- Adjusted ETA for all remaining stations based on current delay
- Accounts for historical delay recovery rates per route

### 2.4 ML-Powered Delay Prediction
- Input: train number, target station, journey date
- Output: predicted delay in minutes and a confidence score
- Powered by an XGBoost model trained on historical delay data

### 2.5 Route and Station Information
- Complete route with all intermediate stations, scheduled times, platform numbers, and distances
- Station profiles including zone, facilities, and connecting trains

### 2.6 Delay Notifications
- User subscribes to a train with a configurable delay threshold (e.g., 30+ minutes)
- Real-time push via WebSocket for active sessions
- Extensible design for email and SMS delivery

### 2.7 Analytics Dashboard
- System-wide delay statistics by zone, season, and train type
- Top delayed trains (weekly/monthly rankings)
- On-time performance trend charts
- Average delay by hour (peak-hour analysis)

### 2.8 Admin Panel
- CRUD management for trains, stations, routes, and schedules
- User account management (activate/deactivate)
- System health monitoring: Kafka consumer lag, Redis hit rate, API latency

### 2.9 Authentication and Authorization
- JWT-based stateless authentication (access + refresh token pair)
- Roles: `USER`, `ADMIN`, `STATION_AUTHORITY`
- Role-based access control on all protected routes

### 2.10 Favorites and Alerts
- Users save favorite trains with per-train alert thresholds
- Alert history with notification timestamps
- Bulk subscription across multiple trains

---

## 3. System Architecture

### 3.1 Architecture Decision: Modular Monolith

RailPulse is built as a **modular monolith** architected for eventual microservice decomposition — the pattern followed by Amazon, Netflix, and Uber in their early phases.

| Factor | Modular Monolith | Microservices |
|--------|-----------------|---------------|
| Team size | Optimal for 1–3 developers | Suited to large, independent teams |
| Deployment complexity | Single deployable unit | Multiple services, registries, meshes |
| Data consistency | Single DB transaction | Distributed transactions required |
| Debug & trace | Straightforward | Requires distributed tracing |
| Portfolio value | Demonstrates design discipline | Demonstrates infrastructure maturity |

> **Trade-off acknowledged:** Premature decomposition into microservices shifts engineering effort toward infrastructure (service discovery, inter-service auth, distributed tracing) and away from features. The modular boundaries within the codebase make future decomposition incremental.

### 3.2 High-Level Architecture

```
┌───────────────────────────────────────────────────┐
│                   CLIENT LAYER                    │
│          React Web App  ·  Mobile PWA             │
└──────────────────┬───────────────┬────────────────┘
                   │ HTTP/REST     │ WebSocket
                   ▼               ▼
┌───────────────────────────────────────────────────┐
│          NGINX  (Reverse Proxy / SSL)             │
└──────────────────────────┬────────────────────────┘
                           ▼
┌───────────────────────────────────────────────────┐
│          SPRING BOOT APPLICATION  :8080           │
│                                                   │
│  Auth Module   Train Module   Station Module      │
│  Notif Module  LiveStatus     Analytics Module    │
│                                                   │
│         WebSocket Handler (STOMP/SockJS)          │
└──────────┬─────────────┬──────────────┬───────────┘
           │             │              │
    ┌──────▼──────┐ ┌────▼────┐ ┌──────▼──────┐
    │ PostgreSQL  │ │  Redis  │ │    Kafka    │
    │   :5432     │ │  :6379  │ │   :9092     │
    └─────────────┘ └─────────┘ └──────┬──────┘
                                       │
                              ┌────────▼────────┐
                              │ Python ML Svc   │
                              │  FastAPI :8001  │
                              └─────────────────┘
```

### 3.3 Key Request Flows

#### Live Status Request (Cache-Served)
```
Client → GET /api/v1/trains/{id}/live-status
       → JWT validated by auth filter
       → Redis checked for key "live:{trainNumber}"
       → CACHE HIT → JSON response returned instantly
       → CACHE MISS → PostgreSQL queried → result written to Redis (30s TTL) → returned
```

#### Real-Time Location Update (Event-Driven)
```
GPS / External Source → Location Ingestion Service
  → Kafka topic: train-location-updates
      ├── Consumer: WebSocket Broadcaster → push to subscribed clients
      ├── Consumer: Cache Updater → refresh Redis live status key
      ├── Consumer: Analytics Persister → write to delay_history (PostgreSQL)
      └── Consumer: Delay Checker → if delay > threshold
              → Kafka topic: train-delay-events
                  └── Consumer: Notification Sender → notify subscribed users
```

### 3.4 Data Flow Patterns

| Pattern | Used For |
|---------|----------|
| Cache-Aside | All read-heavy endpoints (train details, station data, live status) |
| Event Sourcing (via Kafka) | Location updates, delay events, notification triggers |
| Pub/Sub (WebSocket) | Real-time UI updates for live status and notifications |
| Request/Response (REST) | Spring Boot → ML service for delay predictions |

---

## 4. Tech Stack

### 4.1 Backend

| Technology | Version | Role | Rationale |
|-----------|---------|------|-----------|
| Java | 17 (LTS) | Language | Records, pattern matching, sealed classes; required by Spring Boot 3.x |
| Spring Boot | 3.2 | Framework | Auto-configuration, rich ecosystem (Security, Data, Kafka, Cache, WebSocket) |
| Spring Security | 6.x | Auth & RBAC | Filter chain, method-level security, stateless JWT support |
| Spring Data JPA / Hibernate | — | ORM | Repository abstraction, JPQL, audit listeners |
| PostgreSQL | 15 | Primary database | ACID, JSONB, GIN indexes, table partitioning, `pg_trgm` |
| Redis | 7 | Cache & pub/sub | Sub-millisecond reads, TTL-based expiry, atomic operations |
| Apache Kafka | 3.x | Event streaming | Decoupled async processing, durable delivery, high throughput |
| WebSocket (STOMP/SockJS) | — | Real-time transport | Topic-based pub/sub over WebSocket with polling fallback |
| Docker / Docker Compose | — | Containerization | Reproducible deployments, one-command startup |

### 4.2 Frontend

| Technology | Role | Rationale |
|-----------|------|-----------|
| React 18 + Vite | UI framework | Concurrent rendering, fast HMR |
| Tailwind CSS | Styling | Utility-first, no CSS conflicts, customizable design tokens |
| Redux Toolkit | State management | Auth state, train data, notifications; RTK Query for API caching |
| SockJS + StompJS | WebSocket client | STOMP subscription management with automatic fallback |
| Recharts | Data visualization | Delay trend charts, station performance, zone comparisons |

### 4.3 ML Service

| Technology | Role |
|-----------|------|
| Python 3.11 + FastAPI | Async inference API with automatic Swagger docs |
| XGBoost | Gradient boosting model for delay regression |
| pandas + scikit-learn | Feature engineering, model evaluation, cross-validation |
| joblib | Model serialization and loading |

---

## 5. Database Design

### 5.1 Entity Overview

```
users ──────────────► favorites
users ──────────────► notifications

trains ─────────────► routes
trains ─────────────► schedules
trains ─────────────► delay_history
trains ─────────────► train_locations
trains ─────────────► favorites
trains ──── (origin/dest) ──── stations

stations ───────────► routes
stations ───────────► delay_history

schedules ──────────► delay_history
schedules ──────────► train_locations
```

### 5.2 Table Schemas

#### `users`

| Column | Type | Notes |
|--------|------|-------|
| `id` | UUID PK | Prevents enumeration attacks vs auto-increment |
| `username` | VARCHAR(50) UNIQUE | |
| `email` | VARCHAR(100) UNIQUE | |
| `password_hash` | VARCHAR(255) | BCrypt hash only, never plaintext |
| `role` | VARCHAR(20) | `USER` · `ADMIN` · `STATION_AUTHORITY` |
| `is_active` | BOOLEAN | Soft deactivation |
| `refresh_token` | VARCHAR(512) | Hashed; invalidated on logout |
| `refresh_expiry` | TIMESTAMP | |
| `created_at` / `updated_at` | TIMESTAMP | Audit fields |

**Indexes:** `email`, `username`

---

#### `trains`

| Column | Type | Notes |
|--------|------|-------|
| `id` | UUID PK | |
| `train_number` | VARCHAR(10) UNIQUE | e.g., "12951" |
| `train_name` | VARCHAR(100) | |
| `train_type` | VARCHAR(30) | `RAJDHANI` · `SHATABDI` · `EXPRESS` · `SUPERFAST` · `INTERCITY` · `LOCAL` · `PASSENGER` · `DURONTO` |
| `origin_station_id` | UUID FK → stations | |
| `destination_station_id` | UUID FK → stations | |
| `total_distance_km` | DECIMAL(8,2) | |
| `run_days` | VARCHAR(7) | Bitmask — `1111111` = daily; `1010100` = Mon/Wed/Fri |
| `total_stoppages` | INTEGER | |
| `is_active` | BOOLEAN | |

**Indexes:** `train_number` (B-Tree), `train_name` (GIN full-text via `pg_trgm`)

---

#### `stations`

| Column | Type | Notes |
|--------|------|-------|
| `id` | UUID PK | |
| `station_code` | VARCHAR(10) UNIQUE | NDLS, CSTM, BCT, MAS |
| `station_name` | VARCHAR(100) | |
| `city`, `state` | VARCHAR | |
| `zone` | VARCHAR(10) | CR · WR · NR · SR · ER · NWR |
| `latitude` / `longitude` | DECIMAL(9,6) | GPS coordinates |
| `num_platforms` | INTEGER | |
| `is_major` | BOOLEAN | Junction or major terminal |

**Indexes:** `station_code`, `zone`, `station_name` (GIN full-text)

---

#### `routes`

One row per (train, station) pair — the complete schedule for a train at each stop.

| Column | Type | Notes |
|--------|------|-------|
| `id` | UUID PK | |
| `train_id` | UUID FK → trains | |
| `station_id` | UUID FK → stations | |
| `sequence_number` | INTEGER | 1 = origin, N = terminal |
| `scheduled_arrival` | TIME | NULL at origin |
| `scheduled_departure` | TIME | NULL at terminal |
| `day_number` | INTEGER | Handles multi-day journeys crossing midnight |
| `distance_from_origin` | DECIMAL(8,2) | km |
| `platform_number` | VARCHAR(5) | |
| `halt_duration_min` | INTEGER | |

**Unique constraints:** `(train_id, station_id)` · `(train_id, sequence_number)`

> **Design note:** `day_number` is critical for trains with journeys exceeding 24 hours. An 18:00 Day 1 departure may have a 02:30 Day 2 arrival — `day_number` captures this accurately.

---

#### `schedules`

One row per (train, journey date) — a specific operational run.

| Column | Type | Notes |
|--------|------|-------|
| `id` | UUID PK | |
| `train_id` | UUID FK → trains | |
| `journey_date` | DATE | |
| `status` | VARCHAR(20) | `SCHEDULED` · `RUNNING` · `ON_TIME` · `DELAYED` · `CANCELLED` · `COMPLETED` |
| `current_delay_min` | INTEGER | Live delay in minutes |
| `cancellation_reason` | VARCHAR(255) | |

**Unique constraint:** `(train_id, journey_date)`

---

#### `delay_history`

The ML training data source — records actual vs. scheduled times at every station for every run.

| Column | Type | Notes |
|--------|------|-------|
| `id` | UUID PK | |
| `train_id` | UUID FK → trains | |
| `station_id` | UUID FK → stations | |
| `schedule_id` | UUID FK → schedules | |
| `journey_date` | DATE | Partition key |
| `scheduled_arrival` / `actual_arrival` | TIMESTAMP | |
| `arrival_delay_min` | INTEGER | Negative = early |
| `scheduled_departure` / `actual_departure` | TIMESTAMP | |
| `departure_delay_min` | INTEGER | |
| `delay_reason` | VARCHAR(100) | `FOG` · `SIGNAL` · `TECHNICAL` · `FLOOD` · `ACCIDENT` · `CROWDING` · `OTHER` |
| `weather_condition` | VARCHAR(30) | |

**Partitioning:** Range-partitioned by `journey_date` (yearly partitions).

> **Design note:** Table partitioning is architecturally significant at scale. Without it, a `WHERE journey_date > '2025-01-01'` query on 50M rows performs a full table scan. With yearly partitions, PostgreSQL prunes irrelevant partitions automatically — reducing query time by an order of magnitude.

---

#### `train_locations`

Hot data — recent location snapshots used to seed Redis and answer live status queries.

| Column | Type | Notes |
|--------|------|-------|
| `id` | UUID PK | |
| `train_id` | UUID FK → trains | |
| `schedule_id` | UUID FK → schedules | |
| `current_station_id` | UUID FK → stations | Last reported station |
| `next_station_id` | UUID FK → stations | Next upcoming station |
| `latitude` / `longitude` | DECIMAL(9,6) | |
| `speed_kmph` | DECIMAL(5,2) | |
| `delay_minutes` | INTEGER | |
| `source` | VARCHAR(20) | `GPS` · `MANUAL` · `API` |
| `recorded_at` | TIMESTAMP | |

**Retention policy:** 7 days of data only; older records archived to `delay_history`.

---

#### `notifications`

| Column | Type | Notes |
|--------|------|-------|
| `id` | UUID PK | |
| `user_id` | UUID FK → users | |
| `train_id` | UUID FK → trains | |
| `notification_type` | VARCHAR(30) | `DELAY` · `ON_TIME` · `CANCELLED` · `PLATFORM_CHANGE` · `PREDICTION` |
| `title` | VARCHAR(100) | |
| `message` | TEXT | |
| `metadata` | JSONB | Flexible payload e.g. `{delay: 45, platform: "3A"}` |
| `is_read` | BOOLEAN | |
| `sent_at` | TIMESTAMP | |
| `expires_at` | TIMESTAMP | Auto-expiry for stale alerts |

---

#### `favorites`

| Column | Type | Notes |
|--------|------|-------|
| `id` | UUID PK | |
| `user_id` | UUID FK → users | |
| `train_id` | UUID FK → trains | |
| `alert_enabled` | BOOLEAN | |
| `alert_threshold_min` | INTEGER | Alert if delay exceeds this value (default: 30) |

**Unique constraint:** `(user_id, train_id)`

---

## 6. API Design

### Design Principles

- **Base URL:** `/api/v1/` — versioned from day one to allow `/api/v2/` without breaking clients
- **Consistent response envelope:** all responses include `success`, `data`, `message`, `timestamp`
- **Pagination:** all list endpoints accept `page`, `size`, and `sort` query parameters
- **Error format:** RFC 7807 Problem Details, with machine-readable `code` fields

### Response Envelope

```json
{
  "success": true,
  "data": { },
  "message": "Operation successful",
  "timestamp": "2025-06-15T10:30:00Z",
  "pagination": { "page": 0, "size": 20, "totalElements": 150, "totalPages": 8 }
}
```

### Error Envelope

```json
{
  "success": false,
  "error": {
    "code": "TRAIN_NOT_FOUND",
    "message": "Train with number 99999 does not exist",
    "field": null,
    "timestamp": "2025-06-15T10:30:00Z"
  }
}
```

---

### 6.1 Authentication Endpoints

| Method | Path | Auth | Description |
|--------|------|------|-------------|
| `POST` | `/auth/register` | None | Create a new user account |
| `POST` | `/auth/login` | None | Authenticate; receive access + refresh tokens |
| `POST` | `/auth/refresh` | Refresh token | Rotate tokens; old refresh token invalidated |
| `POST` | `/auth/logout` | Bearer token | Invalidate refresh token; blacklist access token in Redis |

**Registration validation:** username (3–50 chars, alphanumeric + underscore), email format, password (min 8 chars, requires uppercase, digit, special character).

---

### 6.2 Train Endpoints

| Method | Path | Auth | Description |
|--------|------|------|-------------|
| `GET` | `/trains` | None | Paginated list of all active trains |
| `GET` | `/trains/search?q=&from=&to=&type=` | None | Fuzzy full-text search with optional filters |
| `GET` | `/trains/{trainNumber}` | None | Train details including avg delay and on-time % |
| `GET` | `/trains/{trainNumber}/live-status` | Required | Current position, speed, delay, upcoming ETAs |
| `GET` | `/trains/{trainNumber}/route` | None | Full route with all stations, times, platforms, distances |
| `GET` | `/trains/{trainNumber}/delay-history` | None | Historical delay records; filterable by station and date range |

**Implementation notes:**
- Search uses PostgreSQL `pg_trgm` for fuzzy matching ("Rajdhni" → "Rajdhani Express")
- Live status is Redis-first; PostgreSQL is the fallback on cache miss

---

### 6.3 Station Endpoints

| Method | Path | Auth | Description |
|--------|------|------|-------------|
| `GET` | `/stations/search?q=` | None | Search by name or code |
| `GET` | `/stations/{stationCode}` | None | Station profile |
| `GET` | `/stations/{stationCode}/trains` | None | All trains stopping here with scheduled times |

---

### 6.4 Favorites Endpoints

| Method | Path | Auth | Description |
|--------|------|------|-------------|
| `GET` | `/favorites` | Required | User's saved trains with current status |
| `POST` | `/favorites` | Required | Add a train to favorites |
| `DELETE` | `/favorites/{trainNumber}` | Required | Remove from favorites |
| `PATCH` | `/favorites/{trainNumber}/alert` | Required | Update alert threshold |

---

### 6.5 Prediction Endpoints

| Method | Path | Auth | Description |
|--------|------|------|-------------|
| `GET` | `/predict/delay?train=&station=&date=` | Required | ML-powered delay forecast |

**Response includes:** predicted delay in minutes, delay category (`NONE`/`MILD`/`MODERATE`/`SEVERE`), confidence score, and key contributing factors.

---

### 6.6 Analytics Endpoints

| Method | Path | Auth | Description |
|--------|------|------|-------------|
| `GET` | `/analytics/overview` | ADMIN / AUTHORITY | System-wide delay KPIs: avg delay, on-time %, worst train, worst station, delay by zone |
| `GET` | `/analytics/trains/{trainNumber}/stats` | ADMIN / AUTHORITY | Per-train stats: by day of week, season, station, 6-month trend |

---

### 6.7 Admin Endpoints

| Method | Path | Auth | Description |
|--------|------|------|-------------|
| `GET` | `/admin/users` | ADMIN | List all users |
| `POST` | `/admin/trains` | ADMIN | Create train |
| `PUT` | `/admin/trains/{trainNumber}` | ADMIN | Update train |
| `DELETE` | `/admin/trains/{trainNumber}` | ADMIN | Delete train |

---

### 6.8 Notification Endpoints

| Method | Path | Auth | Description |
|--------|------|------|-------------|
| `GET` | `/notifications?unread=true` | Required | Paginated notification list |
| `PATCH` | `/notifications/{id}/read` | Required | Mark single notification read |
| `PATCH` | `/notifications/read-all` | Required | Mark all notifications read |

---

### 6.9 HTTP Status Code Guide

| Code | When Used |
|------|-----------|
| `200 OK` | Successful GET, PATCH |
| `201 Created` | Successful POST (resource created) |
| `204 No Content` | Successful DELETE |
| `400 Bad Request` | Validation failure |
| `401 Unauthorized` | Missing or invalid JWT |
| `403 Forbidden` | Valid JWT but insufficient role |
| `404 Not Found` | Resource does not exist |
| `409 Conflict` | Duplicate resource (email already registered, duplicate favorite) |
| `429 Too Many Requests` | Rate limit exceeded |
| `500 Internal Server Error` | Unexpected server fault |

---

## 7. Redis Strategy

Redis serves four distinct purposes in RailPulse. Using the right data structure for each use case is a critical architectural decision.

### 7.1 API Response Cache (String / JSON)

Responses for frequently-read, slowly-changing data are serialized to JSON and stored with TTLs calibrated to data volatility.

| Cache Key Pattern | Data | TTL | Invalidation Trigger |
|------------------|------|-----|---------------------|
| `cache:trains:{number}` | Train metadata | 1 hour | Admin updates train |
| `cache:stations:all` | Station list | 24 hours | Admin updates station |
| `cache:search:{query}` | Search results | 5 minutes | Implicit expiry |
| `live:{trainNumber}` | Live train status | 30 seconds | Location event arrives |
| `cache:route:{number}` | Route data | 24 hours | Schedule changes |
| `predict:{number}:{station}:{date}` | ML prediction | 10 minutes | Implicit expiry |
| `cache:favorites:{userId}` | User favorites | 15 minutes | User modifies favorites |
| `rate:{userId}:{minute}` | Rate limit counter | 60 seconds | Auto-expiry |
| `blacklist:jwt:{jti}` | Revoked JWT IDs | Token remaining TTL | Auto-expiry |

**Pattern:** Cache-Aside — the application checks Redis before querying PostgreSQL; on a cache miss, the DB result is written to Redis before returning.

---

### 7.2 Live Train Location (Hash)

Live status data is stored as a Redis Hash for efficient partial field access. This avoids deserializing a full JSON blob when only the delay field is needed.

**Key:** `live:{trainNumber}`  
**Fields:** `currentStation`, `nextStation`, `delayMinutes`, `speedKmph`, `latitude`, `longitude`, `lastUpdated`  
**TTL:** 5 minutes — auto-expires if a train completes its journey or stops reporting.

This structure eliminates direct PostgreSQL hits for live status under concurrent load.

---

### 7.3 Rate Limiting (Atomic Counter)

Rate limiting uses atomic Redis `INCR` operations with a 60-second TTL window.

| User Type | Limit |
|-----------|-------|
| Authenticated user | 200 requests / minute |
| Unauthenticated | 30 requests / minute |
| Admin endpoints | 1,000 requests / minute |

Implementation uses the **Bucket4j** library backed by Redis for accurate distributed rate limiting across multiple application instances.

---

### 7.4 JWT Blacklist (Set / String)

JWT access tokens are stateless by design, but logout must invalidate tokens that have not yet expired. When a user logs out, the token's unique `jti` claim is written to Redis with a TTL matching the token's remaining lifetime. Every authenticated request checks for the `jti` in the blacklist before proceeding.

---

## 8. Kafka Architecture

### 8.1 Why Kafka?

When a train location update arrives, multiple independent actions must occur simultaneously:

- Update Redis live status
- Push to WebSocket subscribers
- Persist to `delay_history`
- Check for delay threshold breach and trigger notifications
- Feed ML model retraining pipeline

Synchronous chaining of these operations creates coupling, cumulative latency, and cascading failure risk. Kafka decouples producers from consumers entirely — each consumer group processes events independently, scales horizontally, and retries on failure without affecting others.

---

### 8.2 Topic Design

| Topic | Partitions | Retention | Partition Key |
|-------|-----------|-----------|---------------|
| `train-location-updates` | 10 | 7 days | `trainNumber` — guarantees ordering per train |
| `train-delay-events` | 5 | 30 days | `trainNumber` |
| `notification-events` | 10 | 3 days | `userId` |

---

### 8.3 Event Schemas

#### `TrainLocationEvent`

| Field | Type | Description |
|-------|------|-------------|
| `eventId` | UUID | Unique event identifier |
| `eventType` | String | `LOCATION_UPDATE` |
| `trainNumber` | String | |
| `scheduleId` | UUID | |
| `journeyDate` | Date | |
| `currentStationCode` | String | |
| `nextStationCode` | String | |
| `latitude` / `longitude` | Float | |
| `speedKmph` | Float | |
| `delayMinutes` | Integer | |
| `timestamp` | ISO 8601 | |

#### `TrainDelayEvent`

| Field | Type | Description |
|-------|------|-------------|
| `eventId` | UUID | |
| `trainNumber` | String | |
| `previousDelayMinutes` | Integer | |
| `currentDelayMinutes` | Integer | |
| `delayDelta` | Integer | Change in delay |
| `exceedsThreshold` | Boolean | Triggers notification pipeline |
| `affectedUpcomingStations` | String[] | Station codes impacted |

---

### 8.4 Consumer Group Architecture

```
PRODUCERS                     TOPICS                        CONSUMER GROUPS
─────────                     ──────                        ───────────────

LocationIngestionService ──► train-location-updates ──────► websocket-broadcaster
                                                     ──────► redis-cache-updater
                                                     ──────► delay-checker

delay-checker ─────────────► train-delay-events ──────────► notification-trigger
                                                 ──────────► delay-history-persister
                                                 ──────────► ml-data-collector

notification-trigger ───────► notification-events ─────────► email-notification-sender
                                                   ─────────► push-notification-sender
                                                   ─────────► websocket-notification-pusher
```

**Key design properties:**
- Each consumer group maintains an independent offset — they process the same event stream at their own pace
- If `websocket-broadcaster` fails, `redis-cache-updater` continues unaffected
- Adding a new consumer group (e.g., analytics enrichment) requires zero changes to producers

---

## 9. WebSocket Design

### 9.1 Protocol Choice: STOMP over SockJS

Raw WebSocket provides a bidirectional byte channel with no concept of topics or subscriptions. STOMP adds a pub/sub semantic layer. SockJS provides automatic fallback to XHR-streaming and long-polling for environments where WebSocket is blocked (e.g., corporate firewalls).

| Destination Type | Pattern | Used For |
|-----------------|---------|----------|
| Broadcast topic | `/topic/train/{number}/location` | Live location updates for a specific train |
| User queue | `/user/queue/notifications` | User-specific notification delivery |

---

### 9.2 Subscription Model

```mermaid
sequenceDiagram
    participant Client
    participant Spring (STOMP)
    participant Kafka Consumer

    Client->>Spring (STOMP): Connect to /ws (with JWT)
    Client->>Spring (STOMP): Subscribe to /topic/train/12951/location
    Spring (STOMP)-->>Client: Current status (immediate)

    Kafka Consumer->>Spring (STOMP): Location event received
    Spring (STOMP)-->>Client: Live update pushed
    Spring (STOMP)-->>Client: Live update pushed
```

---

### 9.3 End-to-End Real-Time Flow

```
GPS Device / External API
  → LocationIngestionService (HTTP POST)
  → Kafka: train-location-updates
  → Consumer: websocket-broadcaster
  → SimpMessagingTemplate.convertAndSend("/topic/train/12951/location", payload)
  → All connected clients subscribed to that topic receive the update
  → React state update → component re-renders with new position and delay data
```

No polling. No manual refresh. Updates arrive within ~1 second of the source event.

---

### 9.4 Reconnection and Resilience

- Client auto-reconnects after 5 seconds on disconnect
- On reconnect, the client resubscribes to its previous topics
- If WebSocket is unavailable, SockJS falls back to long-polling transparently
- Server sends current status immediately on new subscription (no waiting for the next event)

---

## 10. Delay Prediction Engine

### 10.1 Problem Formulation

| Task | Output |
|------|--------|
| Regression | Predicted delay in minutes |
| Classification | Delay category: `NONE` / `MILD` / `MODERATE` / `SEVERE` |

Both outputs are returned to users: a numeric estimate ("~38 minutes") alongside a risk category ("Moderate delay likely") with a confidence score.

---

### 10.2 Feature Set

| Feature | Type | Rationale |
|---------|------|-----------|
| `day_of_week` | Categorical | Weekend patterns differ from weekday |
| `month` | Categorical | Monsoon (Jun–Sep) vs. winter fog (Dec–Jan) |
| `departure_hour` | Numerical | Peak-hour congestion |
| `is_weekend` / `is_holiday` | Binary | Higher passenger load, festival traffic |
| `train_type` | Categorical | Rajdhani has track priority; local does not |
| `zone` | Categorical | Some zones have historically worse performance |
| `hist_avg_delay_train` | Numerical | Best single predictor; rolling 30-day average |
| `hist_avg_delay_station` | Numerical | Station congestion signal |
| `hist_delay_streak` | Numerical | Consecutive delayed runs indicate systemic issue |
| `distance_from_origin` | Numerical | Delays accumulate over distance |
| `sequence_number` | Numerical | Later stops carry more accumulated delay |
| `prev_station_delay` | Numerical | Strong short-term predictor |
| `weather_rain` / `weather_fog` | Binary | Significant seasonal impact, especially NR zone |

---

### 10.3 Algorithm Selection

| Algorithm | Verdict |
|-----------|---------|
| Linear Regression | Too simple; misses non-linear interactions |
| Random Forest | Good baseline; less accurate than XGBoost on this data type |
| **XGBoost** | **Selected** — best accuracy on structured tabular data; handles missing values natively; fast inference |
| Neural Network | Overkill for this feature count; requires more data; hard to explain to stakeholders |

**Key hyperparameter decisions:**
- `max_depth: 6` — prevents overfitting on the structured dataset
- `learning_rate: 0.05` — conservative; compensated by `n_estimators: 500`
- `subsample: 0.8` — stochastic boosting reduces variance
- **Time-based train/test split** — not random, to prevent data leakage (future data informing past predictions)

---

### 10.4 Training Pipeline

```
1. Load delay_history from PostgreSQL (2022–2024)
2. Feature engineering: join with weather data, compute rolling averages
3. Encode categorical features (train type, zone)
4. Time-based split: train on data before cutoff, test on after
5. Train XGBoost with early stopping on validation RMSE
6. Evaluate: RMSE, MAE, per-category accuracy
7. Analyze feature importances (used in API response "key factors")
8. Serialize model to .pkl file
```

---

### 10.5 Inference Service (FastAPI)

The ML service runs as a separate Docker container exposing a REST API. The Spring Boot backend calls it synchronously for prediction requests. Predictions are cached in Redis for 10 minutes to avoid redundant model inference for identical inputs.

**Integration path:**  
`React → GET /api/v1/predict/delay → Spring Boot → (Redis cache miss) → POST http://ml-service:8001/predict/delay → XGBoost inference → response`

**Delay categorization thresholds:**

| Category | Predicted Minutes |
|----------|-----------------|
| `NONE` | < 10 |
| `MILD` | 10–29 |
| `MODERATE` | 30–59 |
| `SEVERE` | 60+ |

---

## 11. Folder Structure

### 11.1 Spring Boot Backend

```
railpulse-backend/
├── src/main/java/com/railpulse/
│   ├── config/              # Security, Redis, Kafka, WebSocket, CORS, OpenAPI
│   ├── controller/          # Auth, Train, Station, LiveStatus, Favorites,
│   │                        #   Notifications, Prediction, Analytics, Admin
│   ├── service/             # Business logic per domain
│   ├── repository/          # Spring Data JPA repositories
│   ├── entity/              # JPA entities (BaseEntity for audit fields)
│   ├── dto/
│   │   ├── request/         # Validated input records
│   │   └── response/        # API response shapes (ApiResponse wrapper)
│   ├── kafka/
│   │   ├── producer/        # LocationUpdate, DelayEvent, Notification producers
│   │   ├── consumer/        # LocationUpdate, DelayEvent, Notification consumers
│   │   └── event/           # Event schema POJOs
│   ├── websocket/           # STOMP handlers for location and notifications
│   ├── security/            # JwtTokenProvider, auth filter, UserDetailsService
│   ├── exception/           # GlobalExceptionHandler + typed exceptions
│   ├── scheduler/           # Train status polling, notification cleanup
│   ├── enums/               # TrainType, TrainStatus, NotificationType, etc.
│   └── util/                # Date/time helpers, delay calculator, pagination
└── src/main/resources/
    ├── application.yml          # Base configuration
    ├── application-dev.yml      # Dev profile overrides
    ├── application-prod.yml     # Prod profile overrides
    └── db/migration/            # Flyway versioned migrations (V1–V10)
```

### 11.2 React Frontend

```
railpulse-frontend/src/
├── components/
│   ├── common/          # Navbar, Footer, LoadingSpinner, ErrorBoundary, Pagination
│   ├── train/           # TrainCard, TrainSearch, LiveStatusCard, RouteTimeline,
│   │                    #   DelayBadge, DelayPredictionCard
│   ├── analytics/       # DelayTrendChart, DelayByZoneChart, StationHeatmap, StatsCards
│   └── notifications/   # NotificationBell, NotificationPanel, NotificationItem
├── pages/               # HomePage, TrainSearch, TrainDetail, LiveStatus,
│                        #   Dashboard, Favorites, Profile, Login, Register, Admin
├── hooks/               # useAuth, useWebSocket, useTrainStatus, useNotifications
├── services/            # Axios API layer per domain (train, station, favorite, etc.)
├── store/               # Redux slices: auth, train, notification
└── utils/               # Formatters, constants, JWT helpers
```

### 11.3 ML Service

```
railpulse-ml/
├── app/
│   ├── main.py                    # FastAPI app + model loading at startup
│   ├── api/                       # Routes and Pydantic schemas
│   ├── models/                    # Predictor class + feature engineering
│   └── db/                        # SQLAlchemy connection for feature queries
├── training/
│   ├── train_model.py             # Full training pipeline
│   ├── evaluate_model.py          # Metrics and plots
│   └── data_loader.py             # PostgreSQL data extraction
├── notebooks/                     # EDA and exploratory analysis
└── saved_models/                  # .gitignored; use DVC or S3 for versioning
```

---

## 12. Security Architecture

### 12.1 Token Strategy

RailPulse uses a two-token authentication pattern to balance security and user experience.

| Token | Lifetime | Storage | Purpose |
|-------|---------|---------|---------|
| Access Token | 15 minutes | React memory (Redux store) | Authenticate API requests |
| Refresh Token | 7 days | HttpOnly cookie | Obtain new access tokens without re-login |

**Why memory, not localStorage?**  
`localStorage` is accessible by any JavaScript on the page. An XSS vulnerability exposes every token stored there. In-memory state is cleared on tab close and inaccessible to injected scripts.

**Refresh token security:**
- Stored as a BCrypt hash in the `users` table
- Rotated on every use — each refresh issues a new pair and invalidates the old
- Deleted on logout

**JWT logout (blacklisting):**  
Access tokens remain cryptographically valid until natural expiry. On logout, the token's `jti` (unique ID claim) is written to Redis with a TTL matching the remaining lifetime. Every request checks for the `jti` in the blacklist before proceeding.

---

### 12.2 Authorization Model

| Role | Permissions |
|------|-------------|
| `USER` | Read trains/stations, manage own favorites and notifications, view predictions |
| `STATION_AUTHORITY` | All USER permissions + read analytics, manage trains |
| `ADMIN` | Full access including user management and system administration |

Access is enforced at two levels:
- **URL level** — Spring Security filter chain rejects unauthorized routes before reaching controllers
- **Method level** — `@PreAuthorize` annotations provide fine-grained control within controllers

---

### 12.3 Rate Limiting

Implemented via the **Bucket4j** library with Redis-backed counters for consistency across multiple application instances. Limits are applied per user (authenticated) or per IP (unauthenticated).

---

### 12.4 Input Validation

All inbound request bodies are validated via Bean Validation (`@Valid`) annotations. Constraint violations are caught by the global exception handler and returned as structured 400 responses. Validation covers: format constraints, length bounds, regex patterns (password strength, username format), and semantic rules (email uniqueness checked at service layer).

---

### 12.5 Additional Security Measures

- Passwords hashed with BCrypt (adaptive work factor; resistant to GPU cracking)
- CSRF disabled (stateless JWT API; no cookie-based session)
- CORS explicitly configured per allowed origin
- Containers run as non-root users
- `.env` file for secrets; secrets never committed to source control

---

## 13. Docker Deployment

### 13.1 Service Topology

```
docker-compose up
     │
     ├── postgres        (PostgreSQL 15)
     ├── redis           (Redis 7 with password + maxmemory-policy)
     ├── zookeeper       (Kafka dependency)
     ├── kafka           (Confluent Platform 7.5)
     ├── backend         (Spring Boot; depends_on: postgres, redis, kafka — healthy)
     ├── ml-service      (FastAPI; depends_on: postgres)
     └── frontend        (Nginx serving built React app; depends_on: backend)
```

All services communicate over an internal Docker bridge network (`railpulse-net`). Only required ports are published to the host.

---

### 13.2 Build Strategy

**Backend — Multi-Stage Docker Build:**

| Stage | Base Image | Contents |
|-------|-----------|---------|
| Builder | `maven:3.9-eclipse-temurin-17` | Maven + JDK; compiles the JAR |
| Runtime | `eclipse-temurin:17-jre-alpine` | JRE only; copies JAR from builder |

Result: ~200 MB runtime image vs ~700 MB if built in a single stage.

**Frontend — Multi-Stage Docker Build:**

| Stage | Base Image | Contents |
|-------|-----------|---------|
| Builder | `node:20-alpine` | Node + npm; builds static assets |
| Runtime | `nginx:alpine` | Nginx; serves `/dist` and proxies API + WebSocket |

---

### 13.3 Nginx Configuration Responsibilities

- Serves the React single-page app (all routes return `index.html` for client-side routing)
- Proxies `/api/` requests to the Spring Boot backend
- Proxies `/ws` WebSocket connections with correct upgrade headers
- SSL termination (production)

---

### 13.4 Health Checks

All infrastructure services declare Docker health checks. The Spring Boot backend waits for all three (PostgreSQL, Redis, Kafka) to report healthy before starting. This prevents startup failures caused by race conditions.

---

### 13.5 Environment Configuration

All secrets and environment-specific values (DB credentials, Redis password, JWT secret, API URL) are injected via a `.env` file. An `.env.example` template is committed to the repository; the actual `.env` is git-ignored.

---

## 14. Scalability Design

### 14.1 Identified Bottlenecks and Mitigations

| Bottleneck | Impact | Mitigation Strategy |
|------------|--------|---------------------|
| PostgreSQL read load | DB overwhelmed under concurrent live-status requests | Redis caching (99%+ cache hit rate target for live status) |
| WebSocket connections | Stateful connections tied to a single instance | Redis Pub/Sub as a shared message bus; any instance can push to any client |
| Kafka throughput | Location event volume from 13,000+ trains | Partitioned topics; consumer group horizontal scaling |
| ML inference | CPU-bound prediction requests | Cached predictions in Redis (10 min TTL); multiple FastAPI instances behind load balancer |
| notification fan-out | One delay event → thousands of user notifications | Async Kafka pipeline; batch DB inserts; selective delivery |

---

### 14.2 Horizontal Scaling

**Application tier** scales horizontally because it is stateless:
- Auth state is in JWT (client-side) — not server memory
- Live data is in Redis — not JVM heap
- Adding instances behind a load balancer requires no application changes

**WebSocket sticky routing:**  
WebSocket connections are stateful. Options:
1. IP-hash / cookie-based sticky routing at the load balancer
2. Externalize WebSocket state to Redis Pub/Sub (preferred for multi-instance deployment)

**Database tier** scales via:
- Read replicas (analytics and search queries routed to replicas)
- HikariCP connection pooling (prevents connection exhaustion under concurrent load)
- Partial indexes for frequent filtered queries (e.g., unread notifications, active alerts)

**Kafka** scales by increasing partition count and adding consumer instances — linear throughput scaling per consumer group.

---

### 14.3 Indexing Strategy

Critical indexes beyond primary keys:

| Index | Purpose |
|-------|---------|
| `train_locations(train_id, recorded_at DESC)` | Live status lookups — most frequent query |
| `notifications(user_id) WHERE is_read = FALSE` | Unread notification count and list |
| `favorites(train_id, alert_enabled) WHERE alert_enabled = TRUE` | Called on every delay event |
| `delay_history(train_id, journey_date)` | Analytics queries over time ranges |
| GIN on `trains(to_tsvector(train_name \|\| train_number))` | Full-text search |

---

### 14.4 Cache Impact Model

Without Redis:  
10,000 concurrent users × 1 live-status request per 10 seconds = **1,000 req/s** hitting PostgreSQL.

With Redis (30s TTL, ~95% hit rate):  
~50 req/s hitting PostgreSQL. **~95% reduction in DB read load.**

---

## 15. Development Roadmap

### Phase Overview

| Phase | Focus | Duration (part-time) | Milestone |
|-------|-------|----------------------|-----------|
| 1 | Core data layer + REST APIs | 3–4 weeks | Train/station/route search working in Postman |
| 2 | Authentication & authorization | 1–2 weeks | JWT login/register; protected routes enforced |
| 3 | Favorites + notifications model | 1 week | Users can save trains; notification records created |
| 4 | Redis caching | 1 week | Cache hit verified in Redis CLI; rate limiting active |
| 5 | Kafka integration | 2 weeks | Location event triggers all consumer groups |
| 6 | WebSocket | 1–2 weeks | Two browser tabs receive live updates without polling |
| 7 | React frontend | 3–4 weeks | Full end-to-end flow in browser |
| 8 | ML delay prediction | 2–3 weeks | Enter train + station + date → see predicted delay |
| 9 | Docker + polish | 1 week | `docker-compose up` → everything starts; demo-ready |
| **Total** | | **10–15 weeks** | **Production-ready portfolio project** |

---

### Phase Details

**Phase 1 — MVP Backend**  
Establish all 9 Flyway migrations, JPA entities, repositories, and REST APIs for trains, stations, and routes. Seed with 100+ real trains and 200+ stations. Done when all endpoints return correct data in Postman.

**Phase 2 — Auth**  
BCrypt password hashing, JWT generation and validation, refresh token lifecycle, role-based route protection. Done when 401 is returned for unauthenticated requests to protected routes.

**Phase 3 — Personalization**  
Favorites CRUD, notification record creation, admin CRUD APIs.

**Phase 4 — Redis**  
Spring Data Redis configuration, `@Cacheable` annotations, live status cache (30s TTL), JWT blacklist, Bucket4j rate limiting. Done when cache hits are visible in Redis CLI.

**Phase 5 — Kafka**  
Topic creation, producer for location events, all four consumer groups (Redis updater, WebSocket broadcaster, delay checker, notification sender). Done when publishing one location event triggers the full downstream chain.

**Phase 6 — WebSocket**  
STOMP endpoint configuration, train location and notification subscriptions, Kafka-to-WebSocket bridge. Done when two open browser tabs both receive updates simultaneously.

**Phase 7 — Frontend**  
Train search, live status page, route timeline, favorites, notification bell, login/register, analytics dashboard with Recharts.

**Phase 8 — ML Service**  
Synthetic delay data generation, feature engineering, XGBoost training, FastAPI inference service, Spring Boot integration, React prediction UI.

**Phase 9 — Docker**  
Multi-stage Dockerfiles for all services, complete `docker-compose.yml` with health checks, `.env` management, Nginx configuration.

---

## 16. Resume Impact

### What This Project Demonstrates

**System Design** — Ability to reason about CAP theorem trade-offs, cache invalidation strategies, event-driven decoupling, and monolith-to-microservice decomposition.

**Data Engineering** — Table partitioning for 50M+ row datasets, index strategy for multiple access patterns, N+1 query prevention.

**Concurrency** — Kafka consumer group management, atomic Redis operations for rate limiting, WebSocket session management.

**Security** — Full JWT lifecycle (generation, validation, rotation, blacklisting), BCrypt rationale, RBAC at filter and method level.

**DevOps** — Multi-stage Docker builds, health-check orchestration, Spring profiles for environment separation.

**ML Integration** — Cross-service inference via REST, feature engineering from structured data, model serialization and loading.

---

### Interview Questions This Project Answers

| Question | Demonstrated By |
|----------|----------------|
| "Design a real-time notification system" | Kafka → WebSocket pipeline |
| "How do you handle DB load at scale?" | Redis caching + read replicas + indexing |
| "Explain JWT authentication" | Full token lifecycle with refresh rotation |
| "What's your caching strategy?" | Cache-Aside with TTL calibrated to data volatility |
| "How do microservices communicate?" | Synchronous REST (Spring → ML) + async events (Kafka) |
| "How would you scale this to 10M users?" | Load balancer + Redis cluster + Kafka partitions + read replicas |
| "What design patterns did you use?" | Repository, Service Layer, Builder, Observer (via Kafka), Cache-Aside |
| "How do you ensure data consistency?" | Kafka consumer acknowledgments + transactional DB writes |

---

### Key Talking Points

- *"I partitioned the `delay_history` table by year. Queries that previously scanned 50M rows now touch only the relevant partition, reducing query time from ~8 seconds to under 200ms."*
- *"The location update pipeline uses 5 independent Kafka consumer groups. Each processes events in parallel without coupling — adding a new consumer requires zero changes to any producer."*
- *"JWT logout is stateless at the protocol level, but I use Redis blacklisting on the `jti` claim to invalidate tokens before natural expiry. Tokens are useless even if intercepted after logout."*
- *"Live train status is served from Redis Hashes with a 30-second TTL. Under 10,000 concurrent users, PostgreSQL sees fewer than 50 read requests per second instead of 1,000."*

---

## 17. Gap Analysis & Learning Roadmap

### 17.1 Technology Priority Matrix

```
ESSENTIAL — project is incomplete without these
  ✅ Spring Security + JWT
  ✅ Flyway database migrations
  ✅ Bean Validation (@Valid + GlobalExceptionHandler)
  ✅ Redis + Spring Cache annotations
  ✅ Docker Compose with health checks
  ✅ React Router v6
  ✅ Axios + JWT interceptors
  ✅ Tailwind CSS
  ✅ Pagination (Pageable / Page<T>)

IMPORTANT — significantly increases project depth and interview value
  ⭐ Kafka + Spring Kafka (producers, consumers, acknowledgment)
  ⭐ WebSocket + STOMP + SockJS (Spring + React client)
  ⭐ Redux Toolkit + RTK Query
  ⭐ PostgreSQL advanced (EXPLAIN ANALYZE, GIN/partial indexes)
  ⭐ Recharts analytics dashboard

OPTIONAL — strong differentiators if time permits
  🔵 ML service (Python + FastAPI + XGBoost)
  🔵 Refresh token rotation
  🔵 Bucket4j rate limiting
  🔵 Multi-stage Docker builds
  🔵 Spring Actuator
  🔵 OpenAPI / Swagger 3 documentation

POSTPONE — not appropriate for portfolio phase
  ⏸ Kubernetes / Helm
  ⏸ Elasticsearch (PostgreSQL pg_trgm is sufficient)
  ⏸ OAuth2 / Social Login
  ⏸ CI/CD pipeline (nice-to-have; not core)
  ⏸ Distributed tracing (Zipkin / Jaeger)
  ⏸ GraphQL (REST is simpler and equally demonstrative)
  ⏸ MongoDB (dual-DB adds complexity without adding insight)
```

---

### 17.2 Learning Gap Table

| Topic | Priority | Difficulty | Estimated Time |
|-------|---------|------------|----------------|
| Flyway migrations | Essential | Easy | 1–2 days |
| Bean Validation + GlobalExceptionHandler | Essential | Easy | 1 day |
| Spring Security filter chain + RBAC | Essential | Medium | 4–5 days |
| JWT refresh tokens + rotation | Essential | Medium | 3–4 days |
| Spring Data JPA: JPQL, `@EntityGraph`, Pagination | Essential | Medium | 4–5 days |
| PostgreSQL: GIN/partial indexes, `pg_trgm`, partitioning | Important | Medium | 3–4 days |
| Redis + Spring Cache annotations + TTL config | Essential | Medium | 4–5 days |
| Apache Kafka: concepts + Spring Kafka producers/consumers | Important | Hard | 7–10 days |
| WebSocket + STOMP + SockJS (Spring + React) | Important | Medium | 4–5 days |
| React Router v6 | Essential | Easy | 1–2 days |
| Axios + interceptors | Essential | Easy | 1–2 days |
| Redux Toolkit + RTK Query | Important | Medium | 4–5 days |
| SockJS + StompJS (React client) | Important | Medium | 2–3 days |
| Tailwind CSS responsive layout | Essential | Easy | 3–4 days |
| Docker Compose + multi-stage builds | Essential | Medium | 3–4 days |
| Python + FastAPI | Optional | Medium | 5–7 days |
| pandas + scikit-learn + XGBoost | Optional | Hard | 10–14 days |
| Recharts | Optional | Easy | 1–2 days |
| Bucket4j rate limiting | Optional | Easy | 1 day |
| Spring Actuator | Optional | Easy | 1–2 days |
| OpenAPI / Swagger 3 | Optional | Easy | 1 day |

---

### 17.3 Phase-Wise Learning Sequence

**Weeks 1–2 (Build now)**  
Flyway, Bean Validation, GlobalExceptionHandler, Spring Data JPA pagination. These are low-risk, high-reward — immediately usable in Phase 1.

**Weeks 3–4 (Core security)**  
Spring Security filter chain, `@PreAuthorize`, JWT refresh token lifecycle. This is the foundation that all personalization features depend on.

**Weeks 5–7 (Caching + frontend foundations)**  
Redis + Spring Cache, React Router v6, Axios interceptors, Redux Toolkit, advanced Tailwind CSS, Docker Compose.

**Weeks 8–11 (Advanced distributed features)**  
Kafka (allocate more time — it is the hardest new technology), WebSocket + STOMP on both server and client, PostgreSQL advanced indexing and `EXPLAIN ANALYZE`.

**Weeks 12–14 (Production quality + ML)**  
Python FastAPI, XGBoost training pipeline, Recharts dashboard, Spring Actuator, OpenAPI docs, Docker multi-stage builds.

---

### 17.4 Realistic Timeline

| Scenario | Duration |
|----------|---------|
| Part-time (3–4 hours/day) | 10–15 weeks |
| Full-time study | 6–8 weeks |

---

### 17.5 Architectural Advice

**Build in layers, not breadth.** Complete one layer end-to-end before adding the next. A working Phase 1 with Postman evidence is more valuable than five partially-built phases.

**Invest in the demo experience.** A project that runs in 30 seconds with `docker-compose up` and demonstrates smoothly in 5 minutes is worth more than a feature-rich project that takes 20 minutes to set up.

**Document your decisions.** In both the README and interviews, explain *why* choices were made, not just *what* was built. Articulating the trade-off between Redis TTL lengths or Kafka partitioning strategy demonstrates architectural thinking.

**Know your bottlenecks.** When asked "where would this break?", give a real answer: *"The first bottleneck would be PostgreSQL write throughput for `delay_history` inserts under peak load. The mitigation is async Kafka-based ingestion with batch inserts on the consumer side."*

**Seed realistic data.** 5 trains with 3 stations is not impressive. 100 trains, 200 stations, and 2 years of synthetic delay history makes the analytics dashboard meaningful and the demo compelling.
