# RailPulse – Intelligent Railway Time Tracking and Delay Prediction System
## Complete Software Engineering Blueprint

> Written from the perspective of a Senior Software Architect.
> Think: how would engineers at Uber, Google, or IRCTC actually build this?

---

# TABLE OF CONTENTS

1. Problem Statement
2. Core Features
3. System Architecture
4. Tech Stack
5. Database Design
6. API Design
7. Redis Usage
8. Kafka Usage
9. WebSocket Implementation
10. Delay Prediction Engine
11. Folder Structure
12. Security
13. Docker Deployment
14. Scalability
15. Development Roadmap
16. Resume Impact
17. Gap Analysis & Prerequisite Roadmap

---

# SECTION 1 — PROBLEM STATEMENT

## What Problem Does This System Solve?

India's railway network is the fourth-largest in the world: 68,000+ km of track, 7,500+ stations, 13,000+ passenger trains, and roughly 23 million passengers *every single day*. The existing National Train Enquiry System (NTES) is a reactive system — it tells you a train is already 3 hours late *after the fact*. It doesn't predict delays, doesn't send proactive alerts, and has near-zero personalization.

**Core Pain Points:**
- Passengers spend hours on platforms not knowing when a delayed train will actually arrive.
- No predictive intelligence: is this train historically 2 hours late on rainy Mondays?
- Live status updates are refreshed manually — no push notifications.
- Station authorities cannot see incoming delay patterns to replan platform assignments.
- No analytics: which routes are most problematic? Which seasons cause the most delays?

**RailPulse solves this** by combining live train tracking, historical delay analytics, ML-powered delay prediction, and real-time push notifications into one unified system.

## Who Are the Users?

| User Type | Need |
|-----------|------|
| Regular Passenger | Know if their train is late before leaving home |
| Frequent Traveler | Save favorite trains, get automatic alerts |
| Station Master / Authority | Monitor incoming trains, reassign platforms proactively |
| Railway Admin | See system-wide delay patterns, manage data |
| Developers / Data Analysts | Access analytics API for third-party integrations |

## Real-World Use Cases

**Use Case 1 — The Daily Commuter:**
Rajesh commutes Mumbai–Pune on the Deccan Express every weekday. He marks it as a favorite. On Tuesday morning, RailPulse's ML model sees heavy rainfall data + historical pattern showing this train is 73% likely to be 45+ minutes late on rainy Tuesdays. Rajesh gets a push notification at 6:45 AM, 2 hours before departure — before he even leaves home.

**Use Case 2 — Station Management:**
Jaipur Junction has Platform 3 reserved for the 12958 Rajdhani. The train is showing a 90-minute delay in the system. The station master receives an automated alert and reallocates Platform 3 to another train, reducing congestion.

**Use Case 3 — The Analyst Dashboard:**
A railway official wants to know which 20 trains have the worst on-time performance in December. They open the analytics dashboard, filter by month and zone, and see a ranked delay heatmap. No SQL needed.

---

# SECTION 2 — CORE FEATURES

### 2.1 Train Search (by Number / Name)
- Full-text search on train name and number.
- Fuzzy matching (e.g., "Rajdhni" finds "Rajdhani Express").
- Filter by source station, destination station, train type.
- Results cached in Redis for 5 minutes.

### 2.2 Live Train Status
- Current position of a train between two stations.
- Last known station, speed, estimated next arrival.
- Delay status: On Time / Delayed / Cancelled.
- Data sourced from a location ingestion service (simulated or real API).

### 2.3 ETA Prediction for Upcoming Stations
- Given current position + current delay, calculate adjusted ETA for all upcoming stations on the route.
- Account for buffer time, historical recovery rates (some trains recover delay, some accumulate).

### 2.4 Delay Prediction (ML)
- Input: train number + target station + date.
- Output: predicted delay in minutes + confidence level.
- Powered by a trained XGBoost model on historical delay data.
- Features: day of week, weather, season, train type, historical average delay.

### 2.5 Route and Station Information
- Full route with all intermediate stations.
- Scheduled arrival/departure, platform number, distance from origin.
- Station details: code, zone, facilities, connecting trains.

### 2.6 Delay Notifications
- User subscribes to a train for a journey date.
- If delay > user-configured threshold (e.g., 30 mins), send push notification.
- Real-time notifications via WebSocket for users currently on the app.
- Email/SMS notifications for offline users (extensible design).

### 2.7 Analytics Dashboard
- System-wide delay statistics by zone, season, train type.
- Top 10 most delayed trains (weekly, monthly).
- Delay heatmap by station.
- On-time performance % trend charts.
- Average delay by hour of day (peak hours analysis).

### 2.8 Admin Panel
- CRUD for trains, stations, routes, schedules.
- Manage user accounts (activate/deactivate).
- Manually trigger data refresh.
- View system health (Kafka consumer lag, Redis hit rate, API latency).

### 2.9 User Authentication and Authorization
- Register / Login with JWT (Access Token + Refresh Token).
- Roles: `USER`, `ADMIN`, `STATION_AUTHORITY`.
- Role-based access: regular users can't access admin routes.
- Password hashing with BCrypt.

### 2.10 Favorites and Alerts
- Users save favorite trains.
- Per-train alert threshold configuration.
- Alert history: what notifications were sent and when.
- Bulk subscribe to multiple trains for a trip.

---

# SECTION 3 — SYSTEM ARCHITECTURE

## 3.1 Architecture Decision: Microservices vs Monolith

**Design Decision & Rationale:**

For this project, we will use a **Modular Monolith** approach that can be *gradually decomposed* into microservices. Here's why:

| Factor | Monolith | Microservices |
|--------|----------|---------------|
| Team size | 1-3 devs → Monolith wins | Large teams |
| Deployment complexity | Low | Very high |
| Resume value | Shows good design | Shows architecture skill |
| Data consistency | Easy (single DB) | Hard (distributed transactions) |
| Network overhead | None | Significant |
| Debugging | Simple | Complex |

**Our approach:** A well-structured Spring Boot monolith with clear module boundaries (controller → service → repository per domain), Kafka for async communication, and Redis for caching. The codebase will be *architectured* for eventual microservice decomposition — but deployed as one unit initially. This is exactly how Amazon, Netflix, and Uber started.

**Trade-off acknowledged:** If we split into microservices immediately, we'd spend 60% of our time on infrastructure (service discovery, inter-service auth, distributed tracing) and 40% on actual features. For a portfolio project, features matter more.

## 3.2 High-Level Architecture Diagram (ASCII)

```
                        ┌─────────────────────────────────────────────┐
                        │           CLIENT LAYER                      │
                        │   ┌─────────────┐    ┌─────────────────┐    │
                        │   │  React Web  │    │  Mobile (PWA)   │    │
                        │   │  App (3000) │    │                 │    │
                        └───┴──────┬──────┴────┴────────┬────────┘────┘
                                   │  HTTP/REST         │ WebSocket
                                   ▼                    ▼
                        ┌─────────────────────────────────────────────┐
                        │              NGINX (Reverse Proxy)          │
                        │         Load Balancing / SSL Termination    │
                        └──────────────────────┬──────────────────────┘
                                               │
                        ┌──────────────────────▼──────────────────────┐
                        │           SPRING BOOT APPLICATION (8080)    │
                        │                                             │
                        │  ┌───────────┐  ┌───────────┐  ┌────────┐   │
                        │  │   Auth    │  │   Train   │  │Station │   │
                        │  │  Module   │  │  Module   │  │ Module │   │
                        │  └───────────┘  └─────┬─────┘  └────────┘   │
                        │                        │                    │
                        │  ┌───────────┐  ┌─────▼─────┐  ┌────────┐   │
                        │  │  Notif.   │  │ LiveStatus│  │Analyt. │   │
                        │  │  Module   │  │  Module   │  │ Module │   │
                        │  └─────┬─────┘  └─────┬─────┘  └────────┘   │
                        │        │               │                    │
                        │  ┌─────▼───────────────▼──────────────┐     │
                        │  │   WebSocket Handler (STOMP/SockJS)  │    │
                        │  └─────────────────────────────────────┘    │
                        └──────┬───────────────┬─────────────┬────────┘
                               │               │             │
               ┌───────────────▼──┐   ┌────────▼──┐   ┌──────▼───────┐
               │   PostgreSQL     │   │   Redis   │   │    Kafka     │
               │   (Port 5432)    │   │ (Port 6379│   │ (Port 9092)  │
               │                  │   │           │   │              │
               │  • users         │   │ • Cache   │   │ Topics:      │
               │  • trains        │   │   Train   │   │ • location   │
               │  • stations      │   │   Data    │   │   -updates   │
               │  • routes        │   │ • Session │   │ • delay      │
               │  • schedules     │   │   Tokens  │   │   -events    │
               │  • delay_history │   │ • Rate    │   │ • notif      │
               │  • train_locs    │   │   Limits  │   │   -events    │
               │  • notifications │   │ • Live    │   │              │
               │  • favorites     │   │   Status  │   │ Consumers:   │
               └──────────────────┘   └───────────┘   │ • WebSocket  │
                                                      │ • Notif Svc  │
                                                      └──────┬───────┘
                                                             │
                                                   ┌─────────▼────────┐
                                                   │  Python ML Svc   │
                                                   │  FastAPI (8001)  │
                                                   │                  │
                                                   │ • Delay Predict  │
                                                   │ • ETA Predict    │
                                                   │ • XGBoost Model  │
                                                   └──────────────────┘
```

## 3.3 Request Flow (Step-by-Step)

**Flow: User requests live train status**

```
1.  User clicks "Live Status" for Train 12951
2.  React → GET /api/v1/trains/12951/live-status
3.  NGINX forwards to Spring Boot (port 8080)
4.  JwtAuthenticationFilter intercepts → validates JWT
5.  Request reaches LiveStatusController
6.  LiveStatusService called
7.  Redis checked: key = "live:12951" → CACHE HIT → return instantly
8.  (If CACHE MISS) → PostgreSQL queried for last known location
9.  Response built → written to Redis with TTL = 30 seconds
10. JSON response returned to React
11. React updates UI with train position + delay info
```

**Flow: Real-time location update arrives (background)**

```
1.  External source (GPS / Railway API) pushes update
2.  Location ingestion service receives it
3.  KafkaProducer publishes to topic: "train-location-updates"
4.  KafkaConsumer (WebSocketConsumer) receives event
5.  Payload pushed via WebSocket to all connected clients watching 12951
6.  KafkaConsumer (CacheConsumer) also receives → updates Redis key "live:12951"
7.  KafkaConsumer (AnalyticsConsumer) stores in PostgreSQL delay_history
8.  If delay > 30 min: DelayEventProducer → "train-delay-events" topic
9.  NotificationConsumer receives → queries users who favorited 12951
10. Notification records created in PostgreSQL
11. WebSocket push to online users
```

## 3.4 Database Flow

```
Read Path (Optimized):
Client → Spring Boot → Redis (check cache)
                           ↓ MISS
                       PostgreSQL → Spring Boot → Redis (write + TTL) → Client
                           ↓ HIT
                       Spring Boot → Client (0ms DB round trip)

Write Path:
Client → Spring Boot → PostgreSQL (write)
                           ↓
                       Redis (invalidate related cache keys)
                           ↓
                       Kafka (if event needs to be broadcast)
```

## 3.5 Cache Flow (Redis Strategy)

```
Cache-Aside Pattern:
┌─────────┐     GET /trains/12951      ┌──────────────┐
│  Client │ ──────────────────────────▶│ Spring Boot  │
└─────────┘                            └──────┬───────┘
                                              │
                                   Check Redis key: "train:12951"
                                              │
                                    ┌─────────▼─────────┐
                                    │     CACHE HIT?     │
                                    └──┬─────────────┬───┘
                                    YES│             │NO
                                       ▼             ▼
                               Return JSON      Query PostgreSQL
                               instantly        → Store in Redis
                                                  (TTL: 1 hour)
                                                → Return JSON
```

## 3.6 Event Flow (Kafka)

```
PRODUCERS                    KAFKA BROKER              CONSUMERS
─────────                    ────────────              ─────────

LocationIngestionService ──▶ train-location-updates ──▶ WebSocketBroadcaster
                                                    ──▶ RedisLocationUpdater
                                                    ──▶ DelayCalculatorService

ScheduleMonitorService ────▶ train-delay-events    ──▶ NotificationTriggerService
                                                    ──▶ DelayHistoryPersistenceService
                                                    ──▶ MLTrainingDataCollector

NotificationTriggerSvc ────▶ notification-events   ──▶ EmailNotificationService
                                                    ──▶ PushNotificationService
                                                    ──▶ WebSocketNotificationPusher
```

---

# SECTION 4 — TECH STACK

## 4.1 Backend

### Java 17 + Spring Boot 3.2
**Why Java 17?** LTS release with records, pattern matching, sealed classes. Spring Boot 3.x requires Java 17 minimum. Record types make DTOs clean and immutable.

**Why Spring Boot?** Production-proven framework. Auto-configuration reduces boilerplate. Rich ecosystem (Security, Data, Kafka, Cache, WebSocket all first-party).

```java
// Example: Clean DTO using Java 17 Records
public record TrainResponse(
    String trainNumber,
    String trainName,
    String trainType,
    String originStation,
    String destinationStation,
    boolean isActive
) {}
```

### Spring Security + JWT
- Stateless authentication — no server-side sessions.
- Every request carries a signed JWT: `Authorization: Bearer <token>`
- Access token: 15-minute expiry (short-lived for security).
- Refresh token: 7-day expiry, stored in DB, rotated on every use.
- Role-based method security: `@PreAuthorize("hasRole('ADMIN')")`

### Spring Data JPA + Hibernate
- Repository pattern abstracts SQL.
- JPQL and native queries for complex joins.
- `@EntityListeners(AuditingEntityListener.class)` for automatic `createdAt`/`updatedAt`.
- Pagination: `Pageable` interface for all list endpoints.

### PostgreSQL 15
- ACID compliance — critical for financial/booking data.
- JSONB support for flexible metadata storage.
- Excellent indexing (B-Tree, GIN for full-text search).
- `pg_trgm` extension for fuzzy train name search.
- Partitioning: `delay_history` partitioned by year → query performance at scale.

### Redis 7
- In-memory data store — sub-millisecond latency.
- Used for: API response caching, live status caching, rate limiting counters, session-adjacent data, Pub/Sub for lightweight events.
- Spring Cache abstraction: `@Cacheable`, `@CacheEvict`, `@CachePut`.

### Apache Kafka 3.x
- Distributed event streaming platform.
- Decouples producers from consumers — the location ingestion service doesn't need to know about the notification service.
- Durable: messages stored on disk, replayed if a consumer fails.
- High throughput: handles millions of location events per minute.

### WebSocket (STOMP over SockJS)
- STOMP = Simple Text Oriented Messaging Protocol — a message framing layer over WebSocket.
- SockJS = fallback for browsers that don't support WebSocket (uses long-polling instead).
- Spring's `@MessageMapping` + `SimpMessagingTemplate` makes this straightforward.

### Docker + Docker Compose
- Each service runs in an isolated container.
- `docker-compose.yml` orchestrates all 6 services with one command.
- Environment variables managed via `.env` file.

## 4.2 Frontend

### React 18 + Vite
- Component-based UI.
- Vite for fast dev server (HMR in <100ms vs Webpack's seconds).
- React 18: Concurrent rendering, `useTransition` for non-blocking updates.

### Tailwind CSS
- Utility-first — build UI directly in JSX without separate CSS files.
- No CSS naming conflicts, no specificity wars.
- `tailwind.config.js` for custom railway-themed color palette.

### Redux Toolkit
- Centralized state management for auth state, train data, notifications.
- `createSlice` + `createAsyncThunk` for API calls.
- `RTK Query` for automatic caching and cache invalidation of API calls.

### SockJS + StompJS
- Client-side WebSocket connection to Spring backend.
- Subscribe to topics: `/topic/train/12951/location`
- Receive real-time JSON payloads, update UI without page refresh.

### Recharts
- React charting library for the analytics dashboard.
- Delay trend line charts, station performance bar charts.

## 4.3 ML Service (Optional but High-Impact)

### Python 3.11 + FastAPI
- FastAPI: modern, fast Python web framework with automatic Swagger docs.
- Type-hinted with Pydantic models.
- Async by default.

### XGBoost
- Gradient boosting algorithm — industry standard for tabular data prediction.
- Better than Random Forest for most structured datasets.
- Handles missing values natively.
- Model trained offline on historical data, serialized as `.pkl` file.
- Loaded once at FastAPI startup, inference is fast (< 10ms per prediction).

### pandas + scikit-learn
- Data loading and feature engineering.
- `train_test_split`, cross-validation, `GridSearchCV` for hyperparameter tuning.

---

# SECTION 5 — DATABASE DESIGN

## Complete Schema

### 5.1 users

```sql
CREATE TABLE users (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    username        VARCHAR(50)  UNIQUE NOT NULL,
    email           VARCHAR(100) UNIQUE NOT NULL,
    password_hash   VARCHAR(255) NOT NULL,         -- BCrypt hash
    role            VARCHAR(20)  NOT NULL DEFAULT 'USER',
                                                   -- USER | ADMIN | STATION_AUTHORITY
    is_active       BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMP    NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMP    NOT NULL DEFAULT NOW(),
    last_login      TIMESTAMP,
    refresh_token   VARCHAR(512),                  -- Hashed refresh token
    refresh_expiry  TIMESTAMP
);

-- Indexes
CREATE INDEX idx_users_email    ON users(email);
CREATE INDEX idx_users_username ON users(username);
```

**Relationships:** One user → many favorites, many notifications, many alerts.

**Design Decisions:**
- UUID over auto-increment: prevents enumeration attacks (user/1, user/2...).
- `password_hash` stores BCrypt result, never plaintext.
- `refresh_token` stored hashed — even if DB is breached, tokens are useless.
- `role` as VARCHAR (not FK to roles table) — for this scale, acceptable; for enterprise, use a roles table.

---

### 5.2 trains

```sql
CREATE TABLE trains (
    id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    train_number            VARCHAR(10)  UNIQUE NOT NULL,  -- e.g., "12951"
    train_name              VARCHAR(100) NOT NULL,          -- e.g., "Mumbai Rajdhani"
    train_type              VARCHAR(30)  NOT NULL,
                            -- RAJDHANI | SHATABDI | EXPRESS | SUPERFAST | 
                            -- INTERCITY | LOCAL | PASSENGER | DURONTO
    origin_station_id       UUID NOT NULL REFERENCES stations(id),
    destination_station_id  UUID NOT NULL REFERENCES stations(id),
    total_distance_km       DECIMAL(8,2),
    run_days                VARCHAR(7)   NOT NULL DEFAULT '1111111',
                            -- Bitmask: Mon=1,Tue=1,Wed=1... "1010100" = Mon,Wed,Fri
    total_stoppages         INTEGER,
    is_active               BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at              TIMESTAMP    NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMP    NOT NULL DEFAULT NOW()
);

-- Full-text search index for train name
CREATE INDEX idx_trains_name_fts ON trains USING gin(to_tsvector('english', train_name));
CREATE INDEX idx_trains_number ON trains(train_number);
CREATE INDEX idx_trains_origin ON trains(origin_station_id);
CREATE INDEX idx_trains_destination ON trains(destination_station_id);
```

**Relationships:** One train → many routes (stations it stops at), many schedules, many delay_history records, many favorites.

---

### 5.3 stations

```sql
CREATE TABLE stations (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    station_code    VARCHAR(10)  UNIQUE NOT NULL,  -- NDLS, CSTM, BCT, MAS
    station_name    VARCHAR(100) NOT NULL,
    city            VARCHAR(50),
    state           VARCHAR(50),
    zone            VARCHAR(10),                   -- CR, WR, NR, SR, ER, NWR...
    latitude        DECIMAL(9,6),                  -- GPS coordinates
    longitude       DECIMAL(9,6),
    num_platforms   INTEGER DEFAULT 1,
    is_major        BOOLEAN DEFAULT FALSE,          -- Junction / Major station
    created_at      TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_stations_code  ON stations(station_code);
CREATE INDEX idx_stations_zone  ON stations(zone);
CREATE INDEX idx_stations_name_fts ON stations USING gin(to_tsvector('english', station_name));
```

---

### 5.4 routes

```sql
-- This is the "train schedule at each station" table
-- One row per (train, station) pair
CREATE TABLE routes (
    id                    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    train_id              UUID NOT NULL REFERENCES trains(id) ON DELETE CASCADE,
    station_id            UUID NOT NULL REFERENCES stations(id),
    sequence_number       INTEGER NOT NULL,          -- 1 = origin, 2 = first stop...
    scheduled_arrival     TIME,                      -- NULL for origin station
    scheduled_departure   TIME,                      -- NULL for terminal station
    day_number            INTEGER NOT NULL DEFAULT 1, -- 1=day1, 2=day2 (multi-day trains)
    distance_from_origin  DECIMAL(8,2),              -- km from origin
    platform_number       VARCHAR(5),
    halt_duration_min     INTEGER DEFAULT 0,

    UNIQUE(train_id, station_id),
    UNIQUE(train_id, sequence_number)
);

CREATE INDEX idx_routes_train   ON routes(train_id);
CREATE INDEX idx_routes_station ON routes(station_id);
```

**Design Note:** `day_number` handles trains that cross midnight (e.g., a 36-hour journey). If departure is at 18:00 on Day 1, the next station arrival might be 02:30 on Day 2 — `day_number = 2` captures this.

---

### 5.5 schedules

```sql
-- One row per (train, journey_date) — represents a specific run of a train
CREATE TABLE schedules (
    id                    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    train_id              UUID NOT NULL REFERENCES trains(id),
    journey_date          DATE NOT NULL,
    status                VARCHAR(20) NOT NULL DEFAULT 'SCHEDULED',
                          -- SCHEDULED | RUNNING | ON_TIME | DELAYED | CANCELLED | COMPLETED
    current_delay_min     INTEGER DEFAULT 0,        -- Real-time delay in minutes
    cancellation_reason   VARCHAR(255),
    created_at            TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at            TIMESTAMP NOT NULL DEFAULT NOW(),

    UNIQUE(train_id, journey_date)
);

CREATE INDEX idx_schedules_train_date ON schedules(train_id, journey_date);
CREATE INDEX idx_schedules_date       ON schedules(journey_date);
CREATE INDEX idx_schedules_status     ON schedules(status);
```

---

### 5.6 delay_history

```sql
-- Historical record of actual vs scheduled times — the ML training data gold mine
CREATE TABLE delay_history (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    train_id            UUID NOT NULL REFERENCES trains(id),
    station_id          UUID NOT NULL REFERENCES stations(id),
    schedule_id         UUID REFERENCES schedules(id),
    journey_date        DATE NOT NULL,
    scheduled_arrival   TIMESTAMP,
    actual_arrival      TIMESTAMP,
    arrival_delay_min   INTEGER,                    -- actual - scheduled (negative = early)
    scheduled_departure TIMESTAMP,
    actual_departure    TIMESTAMP,
    departure_delay_min INTEGER,
    delay_reason        VARCHAR(100),
                        -- FOG | SIGNAL | TECHNICAL | FLOOD | ACCIDENT | CROWDING | OTHER
    weather_condition   VARCHAR(30),
    recorded_at         TIMESTAMP NOT NULL DEFAULT NOW()
)
PARTITION BY RANGE (journey_date);  -- Partition by year for query performance

-- Create partitions
CREATE TABLE delay_history_2023 PARTITION OF delay_history
    FOR VALUES FROM ('2023-01-01') TO ('2024-01-01');
CREATE TABLE delay_history_2024 PARTITION OF delay_history
    FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');
CREATE TABLE delay_history_2025 PARTITION OF delay_history
    FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');

CREATE INDEX idx_delay_hist_train   ON delay_history(train_id);
CREATE INDEX idx_delay_hist_station ON delay_history(station_id);
CREATE INDEX idx_delay_hist_date    ON delay_history(journey_date);
CREATE INDEX idx_delay_hist_reason  ON delay_history(delay_reason);
```

**Design Note:** Table partitioning is one of the most impressive things you can add to a portfolio project. When `delay_history` has 50 million rows, querying `WHERE journey_date > '2025-01-01'` without partitioning scans 50M rows. With partitioning, PostgreSQL only scans the 2025 partition.

---

### 5.7 train_locations

```sql
-- Real-time / recent location snapshots (hot data — complement with Redis)
CREATE TABLE train_locations (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    train_id            UUID NOT NULL REFERENCES trains(id),
    schedule_id         UUID NOT NULL REFERENCES schedules(id),
    current_station_id  UUID REFERENCES stations(id),   -- Last reported station
    next_station_id     UUID REFERENCES stations(id),   -- Next upcoming station
    latitude            DECIMAL(9,6),
    longitude           DECIMAL(9,6),
    speed_kmph          DECIMAL(5,2),
    delay_minutes       INTEGER DEFAULT 0,
    source              VARCHAR(20) DEFAULT 'GPS',      -- GPS | MANUAL | API
    recorded_at         TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Only keep last 7 days in this table — archive older to delay_history
CREATE INDEX idx_train_loc_train       ON train_locations(train_id);
CREATE INDEX idx_train_loc_recorded_at ON train_locations(recorded_at DESC);
```

---

### 5.8 notifications

```sql
CREATE TABLE notifications (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id             UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    train_id            UUID REFERENCES trains(id),
    notification_type   VARCHAR(30) NOT NULL,
                        -- DELAY | ON_TIME | CANCELLED | PLATFORM_CHANGE | PREDICTION
    title               VARCHAR(100) NOT NULL,
    message             TEXT NOT NULL,
    metadata            JSONB,                          -- Flexible: {delay: 45, platform: "3A"}
    is_read             BOOLEAN NOT NULL DEFAULT FALSE,
    sent_at             TIMESTAMP NOT NULL DEFAULT NOW(),
    expires_at          TIMESTAMP                       -- Notifications auto-expire
);

CREATE INDEX idx_notif_user      ON notifications(user_id, is_read);
CREATE INDEX idx_notif_train     ON notifications(train_id);
CREATE INDEX idx_notif_sent_at   ON notifications(sent_at DESC);
```

---

### 5.9 favorites

```sql
CREATE TABLE favorites (
    id                    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id               UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    train_id              UUID NOT NULL REFERENCES trains(id) ON DELETE CASCADE,
    alert_enabled         BOOLEAN NOT NULL DEFAULT TRUE,
    alert_threshold_min   INTEGER NOT NULL DEFAULT 30,  -- Alert if delay > 30 mins
    created_at            TIMESTAMP NOT NULL DEFAULT NOW(),

    UNIQUE(user_id, train_id)
);

CREATE INDEX idx_fav_user  ON favorites(user_id);
CREATE INDEX idx_fav_train ON favorites(train_id);
```

---

### Entity Relationship Summary

```
users (1) ──────────────── (M) favorites
users (1) ──────────────── (M) notifications

trains (1) ─────────────── (M) favorites
trains (1) ─────────────── (M) routes
trains (1) ─────────────── (M) schedules
trains (1) ─────────────── (M) delay_history
trains (1) ─────────────── (M) train_locations
trains (M) ─────────────── (1) stations [origin]
trains (M) ─────────────── (1) stations [destination]

stations (1) ───────────── (M) routes
stations (1) ───────────── (M) delay_history

schedules (1) ──────────── (M) delay_history
schedules (1) ──────────── (M) train_locations
```

---

# SECTION 6 — API DESIGN

## API Design Principles
- Base URL: `/api/v1/`
- Versioned from day one — allows `/api/v2/` later without breaking existing clients.
- All responses follow a consistent envelope: `{ success, data, message, timestamp }`
- Pagination via `page`, `size`, `sort` query params on all list endpoints.
- Errors follow RFC 7807 Problem Details format.

### Standard Response Envelope

```json
{
  "success": true,
  "data": { ... },
  "message": "Operation successful",
  "timestamp": "2025-06-15T10:30:00Z",
  "pagination": {
    "page": 0,
    "size": 20,
    "totalElements": 150,
    "totalPages": 8
  }
}
```

### Standard Error Response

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

## 6.1 Authentication APIs

### POST /api/v1/auth/register
**Purpose:** Create a new user account

**Request Body:**
```json
{
  "username": "rajesh_kumar",
  "email": "rajesh@example.com",
  "password": "SecurePass@123"
}
```

**Validation Rules:**
- `password`: min 8 chars, must contain uppercase, number, special char
- `email`: valid format, not already registered
- `username`: 3-50 chars, alphanumeric + underscore only

**Response 201 Created:**
```json
{
  "success": true,
  "data": {
    "userId": "550e8400-e29b-41d4-a716-446655440000",
    "username": "rajesh_kumar",
    "email": "rajesh@example.com",
    "role": "USER",
    "createdAt": "2025-06-15T10:30:00Z"
  },
  "message": "Registration successful"
}
```

**Error Responses:**
- `409 Conflict` — Email/username already exists
- `400 Bad Request` — Validation failure

---

### POST /api/v1/auth/login
**Purpose:** Authenticate user, receive JWT tokens

**Request Body:**
```json
{
  "email": "rajesh@example.com",
  "password": "SecurePass@123"
}
```

**Response 200 OK:**
```json
{
  "success": true,
  "data": {
    "accessToken": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...",
    "refreshToken": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...",
    "tokenType": "Bearer",
    "accessExpiresIn": 900,
    "refreshExpiresIn": 604800,
    "user": {
      "userId": "550e8400-e29b-41d4-a716-446655440000",
      "username": "rajesh_kumar",
      "role": "USER"
    }
  }
}
```

**Error Responses:**
- `401 Unauthorized` — Invalid credentials
- `403 Forbidden` — Account deactivated

---

### POST /api/v1/auth/refresh
**Request Body:**
```json
{ "refreshToken": "eyJhbGciOi..." }
```

**Response 200 OK:**
```json
{
  "data": {
    "accessToken": "eyJhbGci...<new token>",
    "refreshToken": "eyJhbGci...<rotated token>"
  }
}
```

### POST /api/v1/auth/logout
**Headers:** `Authorization: Bearer <accessToken>`
**Effect:** Invalidates refresh token in DB, adds access token to Redis blacklist.

---

## 6.2 Train APIs

### GET /api/v1/trains
**Purpose:** Get paginated list of all active trains

**Query Params:** `page=0`, `size=20`, `sort=trainName,asc`

**Response 200 OK:**
```json
{
  "success": true,
  "data": [
    {
      "trainNumber": "12951",
      "trainName": "Mumbai Rajdhani Express",
      "trainType": "RAJDHANI",
      "originStation": { "code": "NDLS", "name": "New Delhi" },
      "destinationStation": { "code": "BCT", "name": "Mumbai Central" },
      "totalDistanceKm": 1384.0,
      "runDays": "1111111"
    }
  ],
  "pagination": { "page": 0, "size": 20, "totalElements": 1247, "totalPages": 63 }
}
```

---

### GET /api/v1/trains/search
**Query Params:**
- `q=rajdhani` — fuzzy text search on name/number
- `from=NDLS` — origin station code (optional)
- `to=BCT` — destination station code (optional)
- `type=RAJDHANI` — train type filter (optional)

**Response:** Same as above, filtered results.

**Implementation note:** Uses PostgreSQL full-text search with `pg_trgm` for fuzzy matching. Results cached in Redis for 5 minutes per unique query string.

---

### GET /api/v1/trains/{trainNumber}
**Response 200 OK:**
```json
{
  "data": {
    "trainNumber": "12951",
    "trainName": "Mumbai Rajdhani Express",
    "trainType": "RAJDHANI",
    "totalDistanceKm": 1384.0,
    "totalStoppages": 6,
    "runDays": "1111111",
    "avgDelayMinutes": 22.5,
    "onTimePct": 68.3,
    "originStation": { "code": "NDLS", "name": "New Delhi", "zone": "NR" },
    "destinationStation": { "code": "BCT", "name": "Mumbai Central", "zone": "WR" }
  }
}
```

**Error:** `404 Not Found` — `{"error": {"code": "TRAIN_NOT_FOUND"}}`

---

### GET /api/v1/trains/{trainNumber}/live-status
**Auth:** Required (Bearer token)

**Response 200 OK:**
```json
{
  "data": {
    "trainNumber": "12951",
    "trainName": "Mumbai Rajdhani Express",
    "journeyDate": "2025-06-15",
    "status": "RUNNING",
    "currentDelayMinutes": 45,
    "lastUpdatedAt": "2025-06-15T14:22:00Z",
    "currentLocation": {
      "betweenStations": {
        "last": { "code": "BRC", "name": "Vadodara Junction" },
        "next": { "code": "ST", "name": "Surat" }
      },
      "speedKmph": 87.5,
      "distanceToNextStationKm": 42.0
    },
    "upcomingStations": [
      {
        "code": "ST",
        "name": "Surat",
        "scheduledArrival": "15:30",
        "expectedArrival": "16:15",
        "delayMinutes": 45
      },
      {
        "code": "BCT",
        "name": "Mumbai Central",
        "scheduledArrival": "18:05",
        "expectedArrival": "18:50",
        "delayMinutes": 45
      }
    ]
  }
}
```

---

### GET /api/v1/trains/{trainNumber}/route
**Response:** Complete route with all stations, scheduled times, distances, platforms.

### GET /api/v1/trains/{trainNumber}/delay-history
**Query Params:** `days=30` (last N days), `station=BRC` (filter by station)

**Response:** Array of delay records for analytics/charts.

---

## 6.3 Station APIs

### GET /api/v1/stations/search?q={query}
### GET /api/v1/stations/{stationCode}
### GET /api/v1/stations/{stationCode}/trains
Returns all trains that stop at this station, with scheduled times.

---

## 6.4 Favorites APIs

### GET /api/v1/favorites
**Auth:** Required

**Response:**
```json
{
  "data": [
    {
      "favoriteId": "uuid",
      "train": {
        "trainNumber": "12951",
        "trainName": "Mumbai Rajdhani Express"
      },
      "alertEnabled": true,
      "alertThresholdMinutes": 30,
      "currentStatus": { "status": "DELAYED", "delayMinutes": 45 }
    }
  ]
}
```

### POST /api/v1/favorites
**Request Body:**
```json
{
  "trainNumber": "12951",
  "alertEnabled": true,
  "alertThresholdMinutes": 30
}
```

**Response:** `201 Created`

**Error:** `409 Conflict` — already in favorites

### DELETE /api/v1/favorites/{trainNumber}
**Response:** `204 No Content`

### PATCH /api/v1/favorites/{trainNumber}/alert
**Request Body:**
```json
{ "alertEnabled": true, "alertThresholdMinutes": 45 }
```

---

## 6.5 Prediction APIs

### GET /api/v1/predict/delay
**Query Params:** `train=12951`, `station=BRC`, `date=2025-06-15`
**Auth:** Required

**Response:**
```json
{
  "data": {
    "trainNumber": "12951",
    "station": "BRC",
    "date": "2025-06-15",
    "prediction": {
      "predictedDelayMinutes": 38,
      "delayCategory": "MODERATE",
      "confidenceScore": 0.82,
      "keyFactors": [
        "Monday historically 23% worse than average for this train",
        "Monsoon season adds avg 18 min on WR routes",
        "This train has been delayed >30 min in 71% of last 30 runs"
      ]
    }
  }
}
```

---

## 6.6 Analytics APIs (Admin/Authority)

### GET /api/v1/analytics/overview
**Auth:** ADMIN or STATION_AUTHORITY role required

**Response:**
```json
{
  "data": {
    "totalTrains": 1247,
    "averageDelayMinutes": 18.4,
    "onTimePct": 72.1,
    "mostDelayedTrain": { "number": "11057", "avgDelay": 94.2 },
    "worstStation": { "code": "LKO", "avgDelay": 47.8 },
    "delayByZone": {
      "NR": 22.1, "WR": 18.4, "CR": 15.2, "SR": 11.8
    }
  }
}
```

### GET /api/v1/analytics/trains/{trainNumber}/stats
Returns detailed delay statistics: by day of week, by season, by station, trend over 6 months.

### GET /api/v1/admin/users
### POST /api/v1/admin/trains
### PUT /api/v1/admin/trains/{trainNumber}
### DELETE /api/v1/admin/trains/{trainNumber}
All require `ADMIN` role.

---

## 6.7 Notification APIs

### GET /api/v1/notifications
**Query Params:** `unread=true`, `page=0`, `size=20`

### PATCH /api/v1/notifications/{id}/read
### PATCH /api/v1/notifications/read-all

---

## 6.8 HTTP Status Code Guide

| Code | When Used |
|------|-----------|
| 200 OK | Successful GET, PATCH |
| 201 Created | Successful POST (resource created) |
| 204 No Content | Successful DELETE |
| 400 Bad Request | Validation failure |
| 401 Unauthorized | Missing/invalid JWT |
| 403 Forbidden | Valid JWT but wrong role |
| 404 Not Found | Resource doesn't exist |
| 409 Conflict | Duplicate resource (email, favorite) |
| 429 Too Many Requests | Rate limit exceeded |
| 500 Internal Server Error | Unexpected server error |

---

# SECTION 7 — REDIS USAGE

## Redis Data Architecture

Redis is used for four distinct purposes in RailPulse. Understanding *which data structure* to use for each use case is a mark of senior engineering.

### 7.1 API Response Caching (String / JSON)

```
Key Pattern: "cache:{endpoint}:{params}"
Example: "cache:trains:search:rajdhani"
Value: Serialized JSON response
TTL Strategy:
  - Static data (stations, train metadata): 1 hour
  - Train search results: 5 minutes
  - Route information: 24 hours
  - Live status: 30 seconds (very hot data)
  - Delay predictions: 10 minutes
```

**Spring implementation:**
```java
@Service
public class TrainService {

    @Cacheable(value = "trains", key = "#trainNumber", unless = "#result == null")
    public TrainResponse getTrainByNumber(String trainNumber) {
        return trainRepository.findByTrainNumber(trainNumber)
            .map(this::toResponse)
            .orElseThrow(() -> new TrainNotFoundException(trainNumber));
    }

    @CacheEvict(value = "trains", key = "#trainNumber")
    public void evictTrainCache(String trainNumber) { }
}
```

**Redis config:**
```java
@Configuration
@EnableCaching
public class RedisConfig {
    @Bean
    public CacheManager cacheManager(RedisConnectionFactory factory) {
        Map<String, RedisCacheConfiguration> configs = new HashMap<>();

        // Live status: 30s TTL
        configs.put("liveStatus", RedisCacheConfiguration.defaultCacheConfig()
            .entryTtl(Duration.ofSeconds(30)));

        // Train details: 1h TTL
        configs.put("trains", RedisCacheConfiguration.defaultCacheConfig()
            .entryTtl(Duration.ofHours(1)));

        // Stations: 24h TTL (almost never change)
        configs.put("stations", RedisCacheConfiguration.defaultCacheConfig()
            .entryTtl(Duration.ofHours(24)));

        return RedisCacheManager.builder(factory)
            .withInitialCacheConfigurations(configs)
            .build();
    }
}
```

### 7.2 Live Train Location (Hash)

Instead of hitting PostgreSQL for every live status request (potentially thousands per second), we store the latest location in Redis as a Hash:

```
Key: "live:12951"
Hash fields:
  currentStation: "BRC"
  nextStation: "ST"
  delayMinutes: "45"
  speed: "87.5"
  latitude: "22.3072"
  longitude: "73.1812"
  lastUpdated: "2025-06-15T14:22:00Z"
  
TTL: 5 minutes (auto-expires if no update → train may have completed journey)
```

```java
// Kafka consumer updates Redis when location event arrives
public void updateLiveLocation(TrainLocationEvent event) {
    String key = "live:" + event.getTrainNumber();
    Map<String, String> locationData = Map.of(
        "currentStation", event.getCurrentStation(),
        "delayMinutes", String.valueOf(event.getDelayMinutes()),
        "lastUpdated", Instant.now().toString()
    );
    redisTemplate.opsForHash().putAll(key, locationData);
    redisTemplate.expire(key, Duration.ofMinutes(5));
}
```

### 7.3 Rate Limiting (String with atomic increment)

```
Key: "rate:{userId}:{endpoint}:{minute}"
Value: request count
TTL: 60 seconds

Algorithm (Token Bucket via Redis):
  1. INCR key
  2. If result == 1: SET EXPIRE = 60
  3. If result > limit: reject with 429
```

Using **Bucket4j** library with Redis backend for production-grade rate limiting:
- Authenticated users: 200 requests/minute
- Unauthenticated: 30 requests/minute
- Admin endpoints: 1000 requests/minute

### 7.4 JWT Blacklist (String Set)

When a user logs out, their access token (still valid for up to 15 more minutes) is added to a Redis blacklist:

```
Key: "blacklist:jwt:{jti}"    -- jti = JWT ID claim
Value: "1"
TTL: Same as remaining token lifetime

On every request: JwtAuthenticationFilter checks if jti is in blacklist
```

### 7.5 Redis TTL Master Strategy

| Data Type | Cache Key | TTL | Invalidation Trigger |
|-----------|-----------|-----|---------------------|
| Train metadata | `train:{number}` | 1 hour | Admin updates train |
| Station list | `stations:all` | 24 hours | Admin updates station |
| Search results | `search:{query}` | 5 min | Implicit expiry |
| Live status | `live:{number}` | 30 sec | Location event arrives |
| Route data | `route:{number}` | 24 hours | Route schedule changes |
| Delay prediction | `predict:{number}:{station}:{date}` | 10 min | Implicit expiry |
| User favorites | `favorites:{userId}` | 15 min | User adds/removes fav |
| Rate limit | `rate:{userId}:{min}` | 60 sec | Auto-expiry |
| JWT blacklist | `blacklist:{jti}` | Token TTL | Auto-expiry |

---

# SECTION 8 — KAFKA USAGE

## Why Kafka (and not just REST or a Queue)?

**The core design decision:** When a train location update arrives, multiple things need to happen simultaneously:
1. Redis needs to be updated (for fast live status).
2. Online users watching this train need a WebSocket push.
3. The DB needs to record the location event.
4. If delay > threshold, notifications need to fire.
5. The ML service needs this data for model retraining.

If you did this synchronously in one HTTP request chain, you'd have coupling, latency stacking, and a single point of failure. Kafka decouples these completely.

## 8.1 Topic Design

```
Topic: train-location-updates
  Partitions: 10 (partition by trainNumber hash → same train's events stay ordered)
  Retention: 7 days
  Replication Factor: 1 (dev) / 3 (production)

Topic: train-delay-events
  Partitions: 5
  Retention: 30 days

Topic: notification-events
  Partitions: 10 (high throughput)
  Retention: 3 days
```

## 8.2 Event Schemas (JSON)

### TrainLocationEvent
```json
{
  "eventId": "uuid",
  "eventType": "LOCATION_UPDATE",
  "trainNumber": "12951",
  "scheduleId": "uuid",
  "journeyDate": "2025-06-15",
  "currentStationCode": "BRC",
  "nextStationCode": "ST",
  "latitude": 22.3072,
  "longitude": 73.1812,
  "speedKmph": 87.5,
  "delayMinutes": 45,
  "timestamp": "2025-06-15T14:22:00Z"
}
```

### TrainDelayEvent
```json
{
  "eventId": "uuid",
  "eventType": "DELAY_UPDATE",
  "trainNumber": "12951",
  "scheduleId": "uuid",
  "previousDelayMinutes": 20,
  "currentDelayMinutes": 45,
  "delayDelta": 25,
  "exceedsThreshold": true,
  "affectedUpcomingStations": ["ST", "BCT"],
  "timestamp": "2025-06-15T14:22:00Z"
}
```

## 8.3 Producers

```java
@Service
@RequiredArgsConstructor
public class LocationUpdateProducer {

    private final KafkaTemplate<String, TrainLocationEvent> kafkaTemplate;

    public void publishLocationUpdate(TrainLocationEvent event) {
        // Key = trainNumber ensures all events for same train go to same partition
        // This guarantees ordering of events for a single train
        kafkaTemplate.send(
            KafkaTopics.TRAIN_LOCATION_UPDATES,
            event.getTrainNumber(),   // Partition key
            event
        ).whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish location event for train {}", 
                    event.getTrainNumber(), ex);
            }
        });
    }
}
```

## 8.4 Consumers

```java
// Consumer Group: websocket-broadcaster
@KafkaListener(
    topics = KafkaTopics.TRAIN_LOCATION_UPDATES,
    groupId = "websocket-broadcaster",
    containerFactory = "locationEventListenerFactory"
)
public void broadcastLocationUpdate(TrainLocationEvent event, 
                                     Acknowledgment acknowledgment) {
    try {
        // Push to all WebSocket subscribers watching this train
        String destination = "/topic/train/" + event.getTrainNumber() + "/location";
        messagingTemplate.convertAndSend(destination, event);
        acknowledgment.acknowledge();
    } catch (Exception e) {
        log.error("WebSocket broadcast failed", e);
        // Do NOT acknowledge — Kafka will redeliver
    }
}

// Consumer Group: redis-updater
@KafkaListener(
    topics = KafkaTopics.TRAIN_LOCATION_UPDATES,
    groupId = "redis-updater"
)
public void updateRedisCache(TrainLocationEvent event) {
    String key = "live:" + event.getTrainNumber();
    redisTemplate.opsForHash().putAll(key, toHashMap(event));
    redisTemplate.expire(key, Duration.ofMinutes(5));
}

// Consumer Group: delay-checker
@KafkaListener(
    topics = KafkaTopics.TRAIN_LOCATION_UPDATES,
    groupId = "delay-checker"
)
public void checkAndFireDelayEvents(TrainLocationEvent event) {
    // If delay threshold exceeded, publish to delay-events topic
    if (event.getDelayMinutes() >= 30) {
        TrainDelayEvent delayEvent = buildDelayEvent(event);
        delayEventProducer.publish(delayEvent);
    }
}
```

## 8.5 Notification Consumer

```java
// Consumer Group: notification-sender
@KafkaListener(topics = KafkaTopics.NOTIFICATION_EVENTS, groupId = "notification-sender")
public void sendNotifications(NotificationEvent event) {
    // Find all users who favorited this train with alert threshold <= event delay
    List<Favorite> subscribers = favoriteRepository
        .findByTrainNumberAndAlertEnabledAndThresholdLte(
            event.getTrainNumber(), true, event.getDelayMinutes());

    // Batch create notification records
    List<Notification> notifications = subscribers.stream()
        .map(fav -> buildNotification(fav.getUserId(), event))
        .collect(Collectors.toList());

    notificationRepository.saveAll(notifications);

    // Push via WebSocket to online users
    subscribers.forEach(fav -> 
        messagingTemplate.convertAndSendToUser(
            fav.getUserId().toString(),
            "/queue/notifications",
            buildNotificationPayload(event)
        )
    );
}
```

---

# SECTION 9 — WEBSOCKET IMPLEMENTATION

## 9.1 Architecture Choice: STOMP over WebSocket

Raw WebSocket is just a bidirectional byte stream — no concept of topics, subscriptions, or message routing. STOMP adds a pub/sub layer:

```
Client subscribes to: /topic/train/12951/location
Server sends to:      /topic/train/12951/location

Client subscribes to: /user/queue/notifications  (user-specific)
Server sends to:      User ID + "/queue/notifications"
```

**SockJS** provides fallback for environments that block WebSocket (corporate firewalls): it falls back to XHR-streaming, then long-polling.

## 9.2 Spring WebSocket Configuration

```java
@Configuration
@EnableWebSocketMessageBroker
public class WebSocketConfig implements WebSocketMessageBrokerConfigurer {

    @Override
    public void registerStompEndpoints(StompEndpointRegistry registry) {
        registry.addEndpoint("/ws")
            .setAllowedOrigins("http://localhost:3000", "https://railpulse.app")
            .withSockJS();  // Enables SockJS fallback
    }

    @Override
    public void configureMessageBroker(MessageBrokerRegistry config) {
        // Prefix for messages FROM client TO server
        config.setApplicationDestinationPrefixes("/app");

        // Prefix for messages FROM server TO client
        config.enableSimpleBroker("/topic", "/queue");

        // User-specific destination prefix
        config.setUserDestinationPrefix("/user");
    }
}
```

## 9.3 WebSocket Controller

```java
@Controller
@RequiredArgsConstructor
public class TrainWebSocketController {

    private final LiveStatusService liveStatusService;

    // Client sends: {"trainNumber": "12951"} to /app/train/subscribe
    // Server responds to: /topic/train/12951/location
    @MessageMapping("/train/subscribe")
    public void subscribeToTrain(@Payload TrainSubscribeRequest request,
                                  SimpMessageHeaderAccessor headerAccessor) {
        // Send current status immediately on subscribe
        LiveStatusResponse currentStatus = liveStatusService
            .getLiveStatus(request.getTrainNumber());
        
        messagingTemplate.convertAndSend(
            "/topic/train/" + request.getTrainNumber() + "/location",
            currentStatus
        );
    }
}
```

## 9.4 Frontend WebSocket Client

```javascript
// hooks/useTrainWebSocket.js
import { useEffect, useRef, useState } from 'react';
import { Client } from '@stomp/stompjs';
import SockJS from 'sockjs-client';

export const useTrainWebSocket = (trainNumber) => {
  const [locationData, setLocationData] = useState(null);
  const clientRef = useRef(null);

  useEffect(() => {
    const token = localStorage.getItem('accessToken');

    const client = new Client({
      webSocketFactory: () => new SockJS('http://localhost:8080/ws'),
      connectHeaders: { Authorization: `Bearer ${token}` },
      reconnectDelay: 5000,  // Auto-reconnect after 5s
      onConnect: () => {
        // Subscribe to real-time location updates
        client.subscribe(`/topic/train/${trainNumber}/location`, (message) => {
          setLocationData(JSON.parse(message.body));
        });

        // Tell server we want updates for this train
        client.publish({
          destination: '/app/train/subscribe',
          body: JSON.stringify({ trainNumber }),
        });
      },
      onDisconnect: () => console.log('WebSocket disconnected')
    });

    client.activate();
    clientRef.current = client;

    return () => client.deactivate();  // Cleanup on unmount
  }, [trainNumber]);

  return locationData;
};
```

## 9.5 Real-Time Update Flow (End to End)

```
1.  GPS device / external source sends location update
2.  LocationIngestionService receives HTTP POST
3.  Publishes TrainLocationEvent to Kafka topic "train-location-updates"
4.  KafkaConsumer (websocket-broadcaster) receives event
5.  messagingTemplate.convertAndSend("/topic/train/12951/location", payload)
6.  Spring sends to all connected WebSocket clients subscribed to that topic
7.  React receives message in onmessage handler
8.  useState update → React re-renders component with new location data
9.  Map marker moves, delay counter updates — all in real time, no polling
```

---

# SECTION 10 — DELAY PREDICTION ENGINE

## 10.1 Problem Formulation

**Task type:** Regression (predict delay in minutes) + Classification (delay category: NONE / MILD / MODERATE / SEVERE)

**Why regression + classification?** We show users both: "Expected delay: 38 minutes" (regression) and "High risk of significant delay" (classification with confidence).

## 10.2 Features Used

| Feature | Type | Description | Why Important |
|---------|------|-------------|---------------|
| day_of_week | Categorical | Mon=0, Sun=6 | Weekend delays differ from weekday |
| month | Categorical | 1-12 | Monsoon (June-Sept) vs winter (Dec-Jan) |
| departure_hour | Numerical | 0-23 | Peak hour trains delayed more |
| is_weekend | Binary | 0/1 | Higher passenger load |
| is_holiday | Binary | 0/1 | Festivals cause extreme delays |
| train_type | Categorical | RAJDHANI, EXPRESS... | Rajdhani has priority, local doesn't |
| zone | Categorical | NR, WR, CR... | Some zones historically worse |
| hist_avg_delay_train | Numerical | Train's avg delay (last 30 days) | Best single predictor |
| hist_avg_delay_station | Numerical | Station's avg delay (last 30 days) | Station congestion |
| hist_delay_streak | Numerical | Consecutive delayed runs | Momentum signal |
| distance_from_origin | Numerical | km | Delays accumulate over distance |
| sequence_number | Numerical | Stop number in route | Later stops have more accumulated delay |
| speed_percentile | Numerical | Speed vs expected | Slow train → likely delayed |
| prev_station_delay | Numerical | Delay at previous station | Strong predictor of next station delay |
| weather_rain | Binary | Rain forecast | Especially impactful for hill routes |
| weather_fog | Binary | Fog forecast | Major delay cause in winter (NR zone) |

## 10.3 Algorithm: XGBoost

**Why XGBoost over other algorithms?**

| Algorithm | Pros | Cons | For This Task |
|-----------|------|------|---------------|
| Linear Regression | Fast, interpretable | Misses non-linear patterns | Too simple |
| Random Forest | Robust, handles outliers | Slower, less accurate | Good baseline |
| XGBoost | Best accuracy on tabular data, handles missing values | Needs tuning | **Our choice** |
| Neural Network | Can learn complex patterns | Needs much more data, hard to explain | Overkill |

**Key XGBoost Hyperparameters:**
```python
params = {
    'n_estimators': 500,
    'max_depth': 6,
    'learning_rate': 0.05,
    'subsample': 0.8,
    'colsample_bytree': 0.8,
    'min_child_weight': 3,
    'objective': 'reg:squarederror',
    'eval_metric': 'rmse'
}
```

## 10.4 Training Process

```python
# training/train_model.py

import pandas as pd
import xgboost as xgb
from sklearn.model_selection import train_test_split, cross_val_score
from sklearn.preprocessing import LabelEncoder
import joblib

def train_delay_predictor():
    # 1. Load historical delay data from PostgreSQL
    df = load_delay_history(start_date='2022-01-01', end_date='2024-12-31')
    
    # 2. Feature Engineering
    df = engineer_features(df)
    
    # 3. Encode categoricals
    le = LabelEncoder()
    df['train_type_enc'] = le.fit_transform(df['train_type'])
    df['zone_enc'] = le.fit_transform(df['zone'])
    
    # 4. Define features and target
    feature_cols = [
        'day_of_week', 'month', 'departure_hour', 'is_weekend',
        'is_holiday', 'train_type_enc', 'zone_enc',
        'hist_avg_delay_train', 'hist_avg_delay_station',
        'distance_from_origin', 'sequence_number',
        'prev_station_delay', 'weather_rain', 'weather_fog'
    ]
    X = df[feature_cols]
    y = df['arrival_delay_min'].clip(lower=0)  # No negative delays in training
    
    # 5. Train/test split (time-based, not random — prevent data leakage)
    train_cutoff = '2024-06-01'
    X_train = X[df['journey_date'] < train_cutoff]
    X_test  = X[df['journey_date'] >= train_cutoff]
    y_train = y[df['journey_date'] < train_cutoff]
    y_test  = y[df['journey_date'] >= train_cutoff]
    
    # 6. Train XGBoost
    model = xgb.XGBRegressor(**params, early_stopping_rounds=50)
    model.fit(X_train, y_train,
              eval_set=[(X_test, y_test)],
              verbose=50)
    
    # 7. Evaluate
    y_pred = model.predict(X_test)
    rmse = np.sqrt(mean_squared_error(y_test, y_pred))
    print(f"Test RMSE: {rmse:.2f} minutes")
    
    # 8. Feature Importance (great for telling users WHY delay is predicted)
    importance = pd.Series(model.feature_importances_, index=feature_cols)
    print(importance.sort_values(ascending=False))
    
    # 9. Save model
    joblib.dump(model, 'saved_models/delay_predictor_v1.pkl')
    joblib.dump(le, 'saved_models/label_encoders.pkl')
    
    return model
```

## 10.5 Inference (FastAPI Service)

```python
# app/main.py

from fastapi import FastAPI
from pydantic import BaseModel
import joblib, numpy as np
from app.feature_engineering import build_feature_vector

app = FastAPI(title="RailPulse ML Service")
model = joblib.load("saved_models/delay_predictor_v1.pkl")

class PredictionRequest(BaseModel):
    train_number: str
    station_code: str
    journey_date: str

class PredictionResponse(BaseModel):
    predicted_delay_minutes: float
    delay_category: str         # NONE | MILD | MODERATE | SEVERE
    confidence_score: float
    key_factors: list[str]

@app.post("/predict/delay", response_model=PredictionResponse)
async def predict_delay(request: PredictionRequest):
    # Build feature vector from request + DB historical data
    features = await build_feature_vector(
        request.train_number,
        request.station_code,
        request.journey_date
    )
    
    feature_array = np.array([features]).reshape(1, -1)
    predicted_minutes = float(model.predict(feature_array)[0])
    predicted_minutes = max(0, predicted_minutes)  # No negative predictions
    
    category = categorize_delay(predicted_minutes)
    
    return PredictionResponse(
        predicted_delay_minutes=round(predicted_minutes, 1),
        delay_category=category,
        confidence_score=calculate_confidence(features, predicted_minutes),
        key_factors=get_key_factors(features, model)
    )

def categorize_delay(minutes: float) -> str:
    if minutes < 10: return "NONE"
    elif minutes < 30: return "MILD"
    elif minutes < 60: return "MODERATE"
    else: return "SEVERE"
```

## 10.6 Integration with Spring Boot

```java
@Service
@RequiredArgsConstructor
public class DelayPredictionService {

    private final RestTemplate restTemplate;
    
    @Value("${ml.service.url}")
    private String mlServiceUrl;

    @Cacheable(value = "predictions", key = "#trainNumber + ':' + #station + ':' + #date")
    public PredictionResponse predictDelay(String trainNumber, String station, String date) {
        String url = mlServiceUrl + "/predict/delay";
        
        Map<String, String> request = Map.of(
            "train_number", trainNumber,
            "station_code", station,
            "journey_date", date
        );
        
        return restTemplate.postForObject(url, request, PredictionResponse.class);
    }
}
```

---

# SECTION 11 — FOLDER STRUCTURE

## 11.1 Spring Boot Backend

```
railpulse-backend/
│
├── src/
│   └── main/
│       ├── java/com/railpulse/
│       │   │
│       │   ├── RailPulseApplication.java         # Entry point + @EnableScheduling
│       │   │
│       │   ├── config/
│       │   │   ├── SecurityConfig.java           # Spring Security filter chain
│       │   │   ├── RedisConfig.java              # CacheManager configuration
│       │   │   ├── KafkaConfig.java              # Producer/Consumer factories
│       │   │   ├── WebSocketConfig.java          # STOMP endpoint registration
│       │   │   ├── RestTemplateConfig.java       # HTTP client for ML service
│       │   │   ├── OpenApiConfig.java            # Swagger/OpenAPI 3 setup
│       │   │   └── CorsConfig.java               # CORS origins policy
│       │   │
│       │   ├── controller/
│       │   │   ├── AuthController.java           # /api/v1/auth/**
│       │   │   ├── TrainController.java          # /api/v1/trains/**
│       │   │   ├── StationController.java        # /api/v1/stations/**
│       │   │   ├── LiveStatusController.java     # /api/v1/trains/{id}/live-status
│       │   │   ├── FavoriteController.java       # /api/v1/favorites/**
│       │   │   ├── NotificationController.java   # /api/v1/notifications/**
│       │   │   ├── PredictionController.java     # /api/v1/predict/**
│       │   │   ├── AnalyticsController.java      # /api/v1/analytics/**
│       │   │   └── AdminController.java          # /api/v1/admin/**
│       │   │
│       │   ├── service/
│       │   │   ├── AuthService.java
│       │   │   ├── TrainService.java
│       │   │   ├── StationService.java
│       │   │   ├── LiveStatusService.java        # Combines Redis + DB for live status
│       │   │   ├── DelayPredictionService.java   # Calls ML microservice
│       │   │   ├── NotificationService.java
│       │   │   ├── FavoriteService.java
│       │   │   ├── AnalyticsService.java
│       │   │   └── RouteService.java
│       │   │
│       │   ├── repository/
│       │   │   ├── UserRepository.java
│       │   │   ├── TrainRepository.java          # Custom @Query for full-text search
│       │   │   ├── StationRepository.java
│       │   │   ├── RouteRepository.java
│       │   │   ├── ScheduleRepository.java
│       │   │   ├── DelayHistoryRepository.java
│       │   │   ├── TrainLocationRepository.java
│       │   │   ├── NotificationRepository.java
│       │   │   └── FavoriteRepository.java
│       │   │
│       │   ├── entity/                           # JPA Entities
│       │   │   ├── BaseEntity.java               # createdAt, updatedAt (abstract)
│       │   │   ├── User.java
│       │   │   ├── Train.java
│       │   │   ├── Station.java
│       │   │   ├── Route.java
│       │   │   ├── Schedule.java
│       │   │   ├── DelayHistory.java
│       │   │   ├── TrainLocation.java
│       │   │   ├── Notification.java
│       │   │   └── Favorite.java
│       │   │
│       │   ├── dto/
│       │   │   ├── request/
│       │   │   │   ├── LoginRequest.java         # Java 17 Record
│       │   │   │   ├── RegisterRequest.java
│       │   │   │   ├── FavoriteRequest.java
│       │   │   │   └── AlertConfigRequest.java
│       │   │   └── response/
│       │   │       ├── ApiResponse.java          # Generic wrapper
│       │   │       ├── AuthResponse.java
│       │   │       ├── TrainResponse.java
│       │   │       ├── LiveStatusResponse.java
│       │   │       ├── StationResponse.java
│       │   │       ├── RouteResponse.java
│       │   │       ├── PredictionResponse.java
│       │   │       └── NotificationResponse.java
│       │   │
│       │   ├── kafka/
│       │   │   ├── producer/
│       │   │   │   ├── LocationUpdateProducer.java
│       │   │   │   ├── DelayEventProducer.java
│       │   │   │   └── NotificationProducer.java
│       │   │   ├── consumer/
│       │   │   │   ├── LocationUpdateConsumer.java
│       │   │   │   ├── DelayEventConsumer.java
│       │   │   │   └── NotificationConsumer.java
│       │   │   └── event/
│       │   │       ├── TrainLocationEvent.java
│       │   │       ├── TrainDelayEvent.java
│       │   │       └── NotificationEvent.java
│       │   │
│       │   ├── websocket/
│       │   │   ├── TrainLocationWebSocketHandler.java
│       │   │   └── NotificationWebSocketHandler.java
│       │   │
│       │   ├── security/
│       │   │   ├── JwtTokenProvider.java         # Generate/validate JWT
│       │   │   ├── JwtAuthenticationFilter.java  # OncePerRequestFilter
│       │   │   ├── CustomUserDetailsService.java # Loads user from DB
│       │   │   └── SecurityConstants.java        # SECRET, EXPIRY constants
│       │   │
│       │   ├── exception/
│       │   │   ├── GlobalExceptionHandler.java   # @RestControllerAdvice
│       │   │   ├── TrainNotFoundException.java
│       │   │   ├── StationNotFoundException.java
│       │   │   ├── DuplicateFavoriteException.java
│       │   │   └── UnauthorizedException.java
│       │   │
│       │   ├── scheduler/
│       │   │   ├── TrainStatusScheduler.java     # Poll/ingest train status periodically
│       │   │   └── NotificationCleanupScheduler.java  # Delete old notifications
│       │   │
│       │   ├── enums/
│       │   │   ├── TrainType.java
│       │   │   ├── TrainStatus.java
│       │   │   ├── NotificationType.java
│       │   │   ├── DelayCategory.java
│       │   │   └── UserRole.java
│       │   │
│       │   └── util/
│       │       ├── DateTimeUtils.java
│       │       ├── DelayCalculator.java
│       │       └── PaginationUtils.java
│       │
│       └── resources/
│           ├── application.yml                   # Base configuration
│           ├── application-dev.yml               # Dev overrides
│           ├── application-prod.yml              # Prod overrides
│           └── db/migration/                     # Flyway migrations
│               ├── V1__create_users.sql
│               ├── V2__create_trains.sql
│               ├── V3__create_stations.sql
│               ├── V4__create_routes.sql
│               ├── V5__create_schedules.sql
│               ├── V6__create_delay_history.sql
│               ├── V7__create_train_locations.sql
│               ├── V8__create_notifications.sql
│               ├── V9__create_favorites.sql
│               └── V10__seed_sample_data.sql
│
├── Dockerfile
├── pom.xml
├── .env.example
└── README.md
```

## 11.2 React Frontend

```
railpulse-frontend/
│
├── public/
│   └── favicon.ico
│
├── src/
│   ├── components/
│   │   ├── common/
│   │   │   ├── Navbar.jsx
│   │   │   ├── Footer.jsx
│   │   │   ├── LoadingSpinner.jsx
│   │   │   ├── ErrorBoundary.jsx
│   │   │   ├── Pagination.jsx
│   │   │   └── EmptyState.jsx
│   │   │
│   │   ├── train/
│   │   │   ├── TrainCard.jsx                  # Search result card
│   │   │   ├── TrainSearch.jsx                # Search input + filters
│   │   │   ├── LiveStatusCard.jsx             # Live location display
│   │   │   ├── RouteTimeline.jsx              # Station-by-station route
│   │   │   ├── DelayBadge.jsx                 # Color-coded delay indicator
│   │   │   └── DelayPredictionCard.jsx        # ML prediction display
│   │   │
│   │   ├── analytics/
│   │   │   ├── DelayTrendChart.jsx            # Recharts LineChart
│   │   │   ├── DelayByZoneChart.jsx           # BarChart
│   │   │   ├── StationHeatmap.jsx             # Delay by station
│   │   │   └── StatsCards.jsx                 # Overview numbers
│   │   │
│   │   └── notifications/
│   │       ├── NotificationBell.jsx           # Header bell with unread count
│   │       ├── NotificationPanel.jsx          # Dropdown list
│   │       └── NotificationItem.jsx
│   │
│   ├── pages/
│   │   ├── HomePage.jsx                       # Search + quick stats
│   │   ├── TrainSearchPage.jsx                # Full search results
│   │   ├── TrainDetailPage.jsx                # Train details + route
│   │   ├── LiveStatusPage.jsx                 # Real-time tracking
│   │   ├── DashboardPage.jsx                  # Analytics dashboard
│   │   ├── FavoritesPage.jsx                  # User's saved trains
│   │   ├── ProfilePage.jsx
│   │   ├── LoginPage.jsx
│   │   ├── RegisterPage.jsx
│   │   └── admin/
│   │       ├── AdminDashboard.jsx
│   │       └── TrainManagement.jsx
│   │
│   ├── hooks/
│   │   ├── useAuth.js                         # Auth state + actions
│   │   ├── useWebSocket.js                    # STOMP connection management
│   │   ├── useTrainStatus.js                  # Polling fallback if WS fails
│   │   └── useNotifications.js               # Real-time notification hook
│   │
│   ├── services/
│   │   ├── api.js                             # Axios instance + interceptors
│   │   ├── authService.js
│   │   ├── trainService.js
│   │   ├── stationService.js
│   │   ├── favoriteService.js
│   │   ├── notificationService.js
│   │   └── analyticsService.js
│   │
│   ├── store/                                 # Redux Toolkit
│   │   ├── index.js                           # Store configuration
│   │   ├── authSlice.js                       # Auth state (user, tokens)
│   │   ├── trainSlice.js                      # Train search + details
│   │   └── notificationSlice.js              # Notification list + unread count
│   │
│   ├── utils/
│   │   ├── formatters.js                      # Date, time, delay formatting
│   │   ├── constants.js                       # API base URL, routes
│   │   └── tokenUtils.js                      # JWT decode, expiry check
│   │
│   ├── App.jsx                                # Router + global providers
│   └── main.jsx                               # ReactDOM.createRoot
│
├── package.json
├── tailwind.config.js
├── vite.config.js
├── Dockerfile
└── .env.example
```

## 11.3 ML Service

```
railpulse-ml/
│
├── app/
│   ├── main.py                                # FastAPI app + startup
│   ├── api/
│   │   ├── routes.py                          # Prediction endpoints
│   │   └── schemas.py                         # Pydantic models
│   ├── models/
│   │   ├── predictor.py                       # Model loading + inference
│   │   └── feature_engineering.py            # Feature computation
│   ├── db/
│   │   └── database.py                        # SQLAlchemy connection for feature data
│   └── utils/
│       └── helpers.py
│
├── training/
│   ├── train_model.py                         # Full training pipeline
│   ├── evaluate_model.py                      # Metrics + plots
│   └── data_loader.py                         # Load from PostgreSQL
│
├── notebooks/
│   └── 01_eda_delay_analysis.ipynb            # Exploratory analysis
│
├── saved_models/
│   └── .gitkeep                               # Models not in Git (use DVC or S3)
│
├── tests/
│   └── test_prediction.py
│
├── requirements.txt
├── Dockerfile
└── README.md
```

---

# SECTION 12 — SECURITY

## 12.1 JWT Authentication (Access + Refresh Tokens)

**Two-token strategy:**

```
Access Token:
  - Lifespan: 15 minutes
  - Stored: React memory (not localStorage!)
  - Contains: userId, email, role, jti (unique ID)
  - Signed with: HS256 / RS256

Refresh Token:
  - Lifespan: 7 days
  - Stored: HttpOnly cookie (not accessible by JavaScript → XSS-safe)
  - DB record: hashed version stored in users table
  - On use: rotated (old token invalidated, new one issued)
  - On logout: DB record deleted
```

**Why access token in memory (not localStorage)?**
localStorage is accessible by any JavaScript on the page. If the site has an XSS vulnerability, an attacker can steal the token. Memory (React state/Redux) is cleared on tab close and not scriptable from injected code.

```java
@Component
public class JwtTokenProvider {

    @Value("${jwt.secret}")
    private String jwtSecret;

    public String generateAccessToken(User user) {
        return Jwts.builder()
            .id(UUID.randomUUID().toString())       // jti for blacklisting
            .subject(user.getId().toString())
            .claim("email", user.getEmail())
            .claim("role", user.getRole())
            .issuedAt(new Date())
            .expiration(new Date(System.currentTimeMillis() + 15 * 60 * 1000)) // 15 min
            .signWith(getSigningKey())
            .compact();
    }

    public boolean validateToken(String token) {
        try {
            Claims claims = extractClaims(token);
            // Check blacklist in Redis
            String jti = claims.getId();
            return !Boolean.TRUE.equals(redisTemplate.hasKey("blacklist:" + jti));
        } catch (JwtException e) {
            return false;
        }
    }
}
```

## 12.2 Spring Security Filter Chain

```java
@Configuration
@EnableMethodSecurity
public class SecurityConfig {

    @Bean
    public SecurityFilterChain filterChain(HttpSecurity http) throws Exception {
        http
            .csrf(csrf -> csrf.disable())          // Stateless API, no CSRF needed
            .sessionManagement(sm -> sm
                .sessionCreationPolicy(SessionCreationPolicy.STATELESS))
            .authorizeHttpRequests(auth -> auth
                // Public endpoints
                .requestMatchers("/api/v1/auth/**").permitAll()
                .requestMatchers(HttpMethod.GET, "/api/v1/trains/**").permitAll()
                .requestMatchers(HttpMethod.GET, "/api/v1/stations/**").permitAll()
                .requestMatchers("/actuator/health").permitAll()
                // Admin only
                .requestMatchers("/api/v1/admin/**").hasRole("ADMIN")
                // Everything else needs auth
                .anyRequest().authenticated()
            )
            .addFilterBefore(jwtAuthFilter, UsernamePasswordAuthenticationFilter.class);
        
        return http.build();
    }
}
```

## 12.3 Role-Based Access Control

```java
// Method-level security
@RestController
@RequestMapping("/api/v1/admin")
public class AdminController {

    @GetMapping("/users")
    @PreAuthorize("hasRole('ADMIN')")
    public ResponseEntity<?> getAllUsers(Pageable pageable) { ... }

    @DeleteMapping("/trains/{id}")
    @PreAuthorize("hasAnyRole('ADMIN', 'STATION_AUTHORITY')")
    public ResponseEntity<?> deleteTrain(@PathVariable UUID id) { ... }
}
```

## 12.4 Rate Limiting with Bucket4j

```java
@Component
public class RateLimitingFilter extends OncePerRequestFilter {

    private final Map<String, Bucket> buckets = new ConcurrentHashMap<>();

    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                     HttpServletResponse response,
                                     FilterChain chain) throws IOException, ServletException {
        String identifier = getIdentifier(request); // IP or userId
        Bucket bucket = buckets.computeIfAbsent(identifier, this::newBucket);

        ConsumptionProbe probe = bucket.tryConsumeAndReturnRemaining(1);

        if (probe.isConsumed()) {
            response.setHeader("X-Rate-Limit-Remaining", 
                String.valueOf(probe.getRemainingTokens()));
            chain.doFilter(request, response);
        } else {
            response.setStatus(HttpStatus.TOO_MANY_REQUESTS.value());
            response.setHeader("X-Rate-Limit-Retry-After-Seconds",
                String.valueOf(TimeUnit.NANOSECONDS.toSeconds(probe.getNanosToWaitForRefill())));
            response.getWriter().write("{\"error\": \"Rate limit exceeded\"}");
        }
    }

    private Bucket newBucket(String key) {
        return Bucket.builder()
            .addLimit(Bandwidth.classic(100, Refill.intervally(100, Duration.ofMinutes(1))))
            .build();
    }
}
```

## 12.5 Input Validation (Bean Validation)

```java
public record RegisterRequest(
    @NotBlank(message = "Username is required")
    @Size(min = 3, max = 50, message = "Username must be 3-50 characters")
    @Pattern(regexp = "^[a-zA-Z0-9_]+$", message = "Username: alphanumeric and _ only")
    String username,

    @NotBlank @Email(message = "Invalid email format")
    String email,

    @NotBlank
    @Size(min = 8, message = "Password must be at least 8 characters")
    @Pattern(
        regexp = "^(?=.*[A-Z])(?=.*[0-9])(?=.*[@#$%^&+=!]).*$",
        message = "Password must contain uppercase, number, and special character"
    )
    String password
) {}

// Controller
@PostMapping("/register")
public ResponseEntity<?> register(@Valid @RequestBody RegisterRequest request) { ... }
// @Valid triggers constraint validation; @ExceptionHandler in GlobalExceptionHandler catches MethodArgumentNotValidException
```

---

# SECTION 13 — DOCKER DEPLOYMENT

## 13.1 Complete docker-compose.yml

```yaml
version: '3.8'

services:

  # ─── PostgreSQL ───────────────────────────────────────────────
  postgres:
    image: postgres:15-alpine
    container_name: railpulse-postgres
    environment:
      POSTGRES_DB: railpulse
      POSTGRES_USER: ${DB_USER}
      POSTGRES_PASSWORD: ${DB_PASSWORD}
    ports:
      - "5432:5432"
    volumes:
      - postgres_data:/var/lib/postgresql/data
      - ./init-scripts:/docker-entrypoint-initdb.d  # Run SQL on first start
    networks:
      - railpulse-net
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ${DB_USER} -d railpulse"]
      interval: 10s
      timeout: 5s
      retries: 5

  # ─── Redis ────────────────────────────────────────────────────
  redis:
    image: redis:7-alpine
    container_name: railpulse-redis
    command: redis-server --requirepass ${REDIS_PASSWORD} --maxmemory 256mb --maxmemory-policy allkeys-lru
    ports:
      - "6379:6379"
    volumes:
      - redis_data:/data
    networks:
      - railpulse-net
    healthcheck:
      test: ["CMD", "redis-cli", "--no-auth-warning", "-a", "${REDIS_PASSWORD}", "ping"]
      interval: 10s
      timeout: 5s
      retries: 5

  # ─── Zookeeper (Kafka dependency) ─────────────────────────────
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    container_name: railpulse-zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    networks:
      - railpulse-net

  # ─── Kafka ────────────────────────────────────────────────────
  kafka:
    image: confluentinc/cp-kafka:7.5.0
    container_name: railpulse-kafka
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
    networks:
      - railpulse-net
    healthcheck:
      test: ["CMD", "kafka-topics", "--bootstrap-server", "localhost:9092", "--list"]
      interval: 30s
      timeout: 10s
      retries: 5

  # ─── Spring Boot Backend ──────────────────────────────────────
  backend:
    build:
      context: ./railpulse-backend
      dockerfile: Dockerfile
    container_name: railpulse-backend
    depends_on:
      postgres:
        condition: service_healthy
      redis:
        condition: service_healthy
      kafka:
        condition: service_healthy
    environment:
      SPRING_PROFILES_ACTIVE: docker
      DB_HOST: postgres
      DB_PORT: 5432
      DB_NAME: railpulse
      DB_USER: ${DB_USER}
      DB_PASSWORD: ${DB_PASSWORD}
      REDIS_HOST: redis
      REDIS_PORT: 6379
      REDIS_PASSWORD: ${REDIS_PASSWORD}
      KAFKA_BOOTSTRAP_SERVERS: kafka:29092
      JWT_SECRET: ${JWT_SECRET}
      ML_SERVICE_URL: http://ml-service:8001
    ports:
      - "8080:8080"
    networks:
      - railpulse-net

  # ─── Python ML Service ────────────────────────────────────────
  ml-service:
    build:
      context: ./railpulse-ml
      dockerfile: Dockerfile
    container_name: railpulse-ml
    depends_on:
      - postgres
    environment:
      DB_URL: postgresql://${DB_USER}:${DB_PASSWORD}@postgres:5432/railpulse
    ports:
      - "8001:8001"
    networks:
      - railpulse-net

  # ─── React Frontend ───────────────────────────────────────────
  frontend:
    build:
      context: ./railpulse-frontend
      dockerfile: Dockerfile
      args:
        VITE_API_URL: http://localhost:8080
    container_name: railpulse-frontend
    depends_on:
      - backend
    ports:
      - "3000:80"       # Nginx serves built React app on port 80 inside container
    networks:
      - railpulse-net

networks:
  railpulse-net:
    driver: bridge

volumes:
  postgres_data:
  redis_data:
```

## 13.2 Backend Dockerfile (Multi-Stage Build)

```dockerfile
# Stage 1: Build
FROM maven:3.9-eclipse-temurin-17 AS builder
WORKDIR /app
COPY pom.xml .
RUN mvn dependency:go-offline -B        # Cache dependencies separately
COPY src ./src
RUN mvn clean package -DskipTests -B

# Stage 2: Runtime (small image)
FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
RUN addgroup -S railpulse && adduser -S railpulse -G railpulse
COPY --from=builder /app/target/*.jar app.jar
USER railpulse                          # Never run as root
EXPOSE 8080
ENTRYPOINT ["java", "-Xmx512m", "-jar", "app.jar"]
```

**Why multi-stage?** The builder stage has Maven + JDK (large). The runtime stage has only JRE (small). Final image: ~200MB vs ~700MB.

## 13.3 Frontend Dockerfile

```dockerfile
# Stage 1: Build React
FROM node:20-alpine AS builder
WORKDIR /app
COPY package*.json ./
RUN npm ci --quiet                      # ci is faster + reproducible vs npm install
COPY . .
ARG VITE_API_URL
ENV VITE_API_URL=$VITE_API_URL
RUN npm run build

# Stage 2: Serve with Nginx
FROM nginx:alpine
COPY --from=builder /app/dist /usr/share/nginx/html
COPY nginx.conf /etc/nginx/conf.d/default.conf
EXPOSE 80
```

```nginx
# nginx.conf — handles React Router (SPA) + proxy to backend
server {
    listen 80;
    root /usr/share/nginx/html;

    # React Router: all routes serve index.html
    location / {
        try_files $uri $uri/ /index.html;
    }

    # Proxy API calls to Spring Boot
    location /api/ {
        proxy_pass http://backend:8080;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
    }

    # Proxy WebSocket
    location /ws {
        proxy_pass http://backend:8080;
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";
    }
}
```

---

# SECTION 14 — SCALABILITY

## 14.1 How RailPulse Handles Millions of Users

Let's reason through this like an interview answer at Amazon:

**What are the bottlenecks?**
1. Database reads (train status queries) — highest volume
2. WebSocket connections (live status watchers) — stateful connections
3. Kafka throughput (location events) — event volume
4. ML inference (prediction requests) — CPU-bound

## 14.2 Load Balancer

```
                         ┌─── nginx / AWS ALB ────┐
               Users ────┤                        ├─── Backend Instance 1
                         │   Round-Robin / Least  ├─── Backend Instance 2
                         │   Connections          ├─── Backend Instance 3
                         └────────────────────────┘

WebSocket sticky sessions:
  - WebSocket connections must go to the SAME backend instance
  - Use IP_HASH or cookie-based sticky routing
  - Or: externalize WebSocket state to Redis Pub/Sub
    (each instance subscribes to Redis, any instance can push)
```

## 14.3 Database Scaling

**Read Replicas:** For every heavy `SELECT` (analytics, search), use a read replica. PostgreSQL primary handles writes; replicas handle reads.

**Connection Pooling:** HikariCP (built into Spring Boot) pools connections. Without it, 1000 requests = 1000 DB connections = DB crash. With it, 1000 requests = 20 shared connections.

**Indexing Strategy:**
```sql
-- Most critical indexes for RailPulse
-- 1. Live status lookups (most frequent query)
CREATE INDEX idx_train_loc_train_time ON train_locations(train_id, recorded_at DESC);

-- 2. User notification list
CREATE INDEX idx_notifications_user_unread ON notifications(user_id) 
    WHERE is_read = FALSE;

-- 3. Favorite alerts lookup (called on every delay event)
CREATE INDEX idx_favorites_alert_train ON favorites(train_id, alert_enabled)
    WHERE alert_enabled = TRUE;

-- 4. Delay history analytics (partitioned + indexed)
CREATE INDEX idx_delay_hist_train_date ON delay_history(train_id, journey_date);

-- 5. Train search (full-text)
CREATE INDEX idx_trains_fts ON trains USING gin(
    to_tsvector('english', train_name || ' ' || train_number)
);
```

**Table Partitioning:** `delay_history` partitioned by year (covered in Section 5). Queries like "last 30 days delay for train X" only scan the current year partition, not the entire table.

## 14.4 Redis as Horizontal Scale Enabler

Without Redis: 10,000 concurrent users × 1 live-status request/10s = 1,000 req/s hitting PostgreSQL → DB overwhelmed.

With Redis: Same 1,000 req/s hits Redis → 1 req/10s hits PostgreSQL (on cache miss). 99.9% reduction in DB load.

Redis Cluster for high availability:
```
Master ─── Replica (reads)
       └── Replica (reads)
Shard 2 ─── Master ─── Replica
Shard 3 ─── Master ─── Replica
```

## 14.5 Kafka as Scale Enabler

Without Kafka: 10,000 trains each sending location updates every 30s = 333 updates/s hitting Spring Boot directly, which then hits DB, Redis, WebSocket, notifications synchronously. Cascading failure risk.

With Kafka: Location updates land in Kafka instantly. 5 consumer groups process independently. Each scales horizontally by adding consumer instances. DB writes lag by 1-2 seconds — totally acceptable for live status.

## 14.6 Horizontal Scaling

```
Spring Boot scales horizontally (stateless):
  - Session state in Redis (not JVM memory)
  - JWT = stateless auth
  - Add more Docker containers behind load balancer

Database scales vertically first, then:
  - Read replicas for analytics queries
  - Partitioning for delay_history
  - Eventually: sharding by zone (NR, WR, CR...)

Kafka scales by adding partitions and consumer instances:
  - 10 partitions = 10 consumer instances in parallel

ML Service scales:
  - Multiple FastAPI instances behind LB
  - Model loaded in memory once at startup (fast inference)
```

---

# SECTION 15 — DEVELOPMENT ROADMAP

## Phase 1: MVP — Core Data + REST APIs (3-4 weeks)

**Goal:** A working backend with database + basic REST APIs. No auth, no Redis, no Kafka yet.

**What to build:**
- Database schema + Flyway migrations (all 9 tables)
- Entity classes + JPA repositories
- TrainController: GET /trains, GET /trains/{id}, GET /trains/search
- StationController: GET /stations, GET /stations/{code}
- RouteController: GET /trains/{id}/route
- Seed database with 20-30 real trains and stations
- Test all APIs with Postman

**Done criteria:** You can search for a train by name, see its route, and see all stations.

## Phase 2: Authentication (1-2 weeks)

**Goal:** Secure the API with JWT. Users can register, login, and access protected endpoints.

**What to build:**
- User registration with BCrypt password hashing
- JWT access token generation (15 min expiry)
- JWT validation filter
- Refresh token (stored in DB)
- Role-based access: ADMIN vs USER
- Protect endpoints: only logged-in users can add favorites
- Basic input validation

**Done criteria:** Login returns tokens. Unauthenticated requests to protected routes return 401.

## Phase 3: Favorites + Notifications (1 week)

**Goal:** Personalization features.

**What to build:**
- POST/GET/DELETE /favorites
- POST /notifications/subscribe
- GET /notifications (user's notification list)
- Admin panel APIs: CRUD for trains/stations

**Done criteria:** Users can save trains and see their favorites list.

## Phase 4: Redis Caching (1 week)

**Goal:** Add caching layer for performance.

**What to build:**
- Spring Data Redis + cache configuration
- Cache train details, station list, search results
- Live status cache (30s TTL)
- Rate limiting filter
- JWT blacklist for logout

**Done criteria:** Repeat requests are served from cache. Verify with Redis CLI.

## Phase 5: Kafka Integration (2 weeks)

**Goal:** Event-driven architecture for location updates and notifications.

**What to build:**
- Kafka producer for location events
- Multiple consumers: Redis updater, delay checker, DB persister
- Notification event pipeline
- `DelayHistoryScheduler`: periodically fetch status and publish events

**Done criteria:** Publishing a location event triggers all downstream consumers.

## Phase 6: WebSocket (1-2 weeks)

**Goal:** Real-time updates to the UI without polling.

**What to build:**
- STOMP WebSocket configuration
- Train location topic subscription
- User-specific notification queue
- Kafka → WebSocket bridge (consumer pushes to connected clients)

**Done criteria:** Two browser tabs show live updates when location event is published.

## Phase 7: React Frontend (3-4 weeks)

**Goal:** Complete, production-looking UI.

**What to build:**
- Train search page with Tailwind styling
- Live status page with WebSocket updates
- Route timeline component
- Favorites management
- Notification bell + panel
- Login/Register pages
- Analytics dashboard with Recharts

**Done criteria:** Full end-to-end flow working in browser.

## Phase 8: Delay Prediction ML (2-3 weeks)

**Goal:** ML-powered delay prediction.

**What to build:**
- Generate synthetic historical delay data (seed script)
- Python FastAPI service + XGBoost model
- Train model on synthetic data
- Integrate Spring Boot with ML service
- Prediction endpoint in React UI

**Done criteria:** Enter train + station + date → see predicted delay.

## Phase 9: Docker Deployment (1 week)

**Goal:** Full system runnable with one command.

**What to build:**
- Dockerfile for backend + frontend + ML
- Complete docker-compose.yml
- Environment variable management (.env)
- Health checks

**Done criteria:** `docker-compose up` starts everything. Visit localhost:3000.

---

# SECTION 16 — RESUME IMPACT

## What This Project Demonstrates

### For Backend / SDE Internship Interviews

**System Design (the most important):**
- Can discuss CAP theorem: "We prioritize Availability and Partition Tolerance for live status; we can serve stale data for 30s."
- Can explain cache invalidation strategies: "Cache-Aside with TTL and event-driven eviction."
- Can justify microservices vs monolith tradeoff with real reasoning.
- Demonstrates knowledge of event sourcing via Kafka consumer groups.

**Data Engineering:**
- Table partitioning: "delay_history is partitioned by year for 10x query speed."
- Index strategy: Can explain which query patterns require which index types.
- N+1 query prevention: JPA `@EntityGraph` or `JOIN FETCH`.

**Concurrency:**
- Kafka consumer groups with `@KafkaListener` + acknowledgment modes.
- Redis atomic operations for rate limiting (`INCR` + `EXPIRE`).
- Thread-safe WebSocket session management.

**Security:**
- JWT lifecycle: generation, validation, blacklisting, rotation.
- BCrypt vs SHA-256 vs MD5 — can explain why BCrypt.
- RBAC with Spring Security method-level annotations.

**DevOps:**
- Multi-stage Docker builds (can explain 3x image size reduction).
- Docker Compose service dependency + health checks.
- Spring profiles (dev/prod environment separation).

**ML Integration:**
- Knows how to call an ML service from Java.
- Understands feature engineering concepts.
- Can explain overfitting, train/test split, why time-based split vs random split.

### Interview Questions This Project Prepares You For

| Question | Answer from This Project |
|----------|--------------------------|
| "Design a real-time notification system" | Kafka + WebSocket pipeline |
| "How do you handle database load at scale?" | Redis caching + read replicas + indexing |
| "Explain JWT authentication" | Full flow with refresh token rotation |
| "What's your approach to caching?" | Cache-Aside with TTL per data type |
| "How do microservices communicate?" | Synchronous REST (Spring → ML) and async events (Kafka) |
| "How would you scale this to 10M users?" | Load balancer + Redis cluster + Kafka partitions + read replicas |
| "What design patterns did you use?" | Repository, Service Layer, Builder, Strategy, Observer (via Kafka) |
| "How do you ensure data consistency?" | Kafka consumer acknowledgments + transactional DB writes |

### Impressive Talking Points

- "I implemented table partitioning on the delay_history table — queries that scanned 50M rows now only scan the current year's partition, reducing query time from 8s to 200ms."
- "The system uses event-driven architecture where a single Kafka topic has 5 independent consumer groups processing events in parallel without coupling."
- "JWT logout uses Redis blacklisting — even though JWT is stateless, I can invalidate tokens before their natural expiry."
- "Live status is served with sub-100ms latency using Redis Hash data structures with 30-second TTL."

---

# SECTION 17 — GAP ANALYSIS AND PREREQUISITE ROADMAP

## 17.1 Full Gap Analysis Table

| Current Knowledge | Missing Concepts | Priority | Difficulty | Estimated Time |
|------------------|-----------------|----------|------------|----------------|
| JWT basics | Refresh tokens, token rotation, JWT blacklist via Redis | Essential | Medium | 3-4 days |
| Spring Boot basics | Spring profiles, @Scheduled, Spring Actuator | Essential | Easy | 2 days |
| Spring Data JPA | JPQL custom queries, @EntityGraph, DB migrations (Flyway), Pagination | Essential | Medium | 4-5 days |
| PostgreSQL | Indexes (B-Tree, GIN), table partitioning, pg_trgm | Important | Medium | 3-4 days |
| Spring Boot basics | Spring Security filter chain, RBAC, SecurityFilterChain DSL | Essential | Medium | 4-5 days |
| None | Redis + Spring Data Redis, cache annotations, TTL strategy | Essential | Medium | 4-5 days |
| None | Kafka concepts + Spring Kafka producers/consumers | Important | Hard | 7-10 days |
| None | WebSocket + STOMP + SockJS in Spring | Important | Medium | 4-5 days |
| React basics | Redux Toolkit + RTK Query | Important | Medium | 4-5 days |
| React basics | React Router v6 | Essential | Easy | 1-2 days |
| React basics | Axios + interceptors, API service layer | Essential | Easy | 1-2 days |
| None | SockJS + StompJS in React | Important | Medium | 2-3 days |
| Basic Tailwind | Advanced Tailwind layout, responsive design | Essential | Easy | 3-4 days |
| Docker basics | Docker Compose, multi-stage builds, networking | Essential | Medium | 3-4 days |
| None | Python + FastAPI | Optional | Medium | 5-7 days |
| None | pandas, scikit-learn, XGBoost | Optional | Hard | 10-14 days |
| None | Recharts for data visualization | Optional | Easy | 1-2 days |
| None | Bean Validation (@Valid, custom validators) | Essential | Easy | 1 day |
| None | Bucket4j rate limiting | Optional | Easy | 1 day |
| None | GlobalExceptionHandler (@RestControllerAdvice) | Essential | Easy | 1 day |
| None | OpenAPI / Swagger 3 documentation | Nice-to-have | Easy | 1 day |
| None | Flyway database migrations | Essential | Easy | 1-2 days |

---

## 17.2 Phase-Wise Learning Roadmap

### Phase 1: Build Immediately (Week 1-2)
*You already have enough knowledge for this.*

- Database schema design (you know PostgreSQL + JPA)
- JPA entities for all 9 tables
- Repositories + basic service layer
- REST APIs for trains, stations, routes (you know Spring Boot + REST)
- Seed data script
- Git setup, README

**New thing to learn now:** Flyway migrations (1 day) and Bean Validation (1 day). Both are easy and immediately useful.

---

### Phase 2: Learn Next (Week 3-4)
*Critical gaps to close for core functionality.*

**Spring Security Advanced (4-5 days) — Medium**
- Why needed: The auth module is the foundation everything else depends on.
- Learn: SecurityFilterChain DSL, OncePerRequestFilter, method-level @PreAuthorize.
- Resource: Official Spring Security docs + Amigoscode YouTube tutorial.

**JWT Refresh Tokens (3-4 days) — Medium**
- Why needed: Access tokens must be short-lived; refresh tokens enable re-auth without re-login.
- Learn: Token rotation, DB storage of hashed refresh token, logout flow.

**Pagination (1 day) — Easy**
- Why needed: Every list endpoint needs pagination; without it, GET /trains returns 1,247 records.
- Learn: `Pageable`, `Page<T>`, `PageRequest.of()`.

**GlobalExceptionHandler (1 day) — Easy**
- Why needed: Without it, Spring returns ugly HTML stack traces on errors.
- Learn: `@RestControllerAdvice`, `@ExceptionHandler`, custom exception classes.

---

### Phase 3: Intermediate Features (Week 5-7)

**Redis + Spring Cache (4-5 days) — Medium**
- Why needed: Without Redis, your app can't handle real load.
- Learn: `@Cacheable`, `@CacheEvict`, `RedisTemplate`, TTL configuration.
- Most important concept: Cache-Aside pattern (check cache → miss → query DB → write cache).

**React Router v6 (1-2 days) — Easy**
- Why needed: Multi-page React app requires routing.
- Learn: `<Route>`, `useNavigate`, `useParams`, protected routes.

**Axios Interceptors (1-2 days) — Easy**
- Why needed: Automatically attach JWT token to every request; handle 401 by refreshing token.
- Learn: `axios.create()`, request interceptor, response interceptor.

**Redux Toolkit (4-5 days) — Medium**
- Why needed: Auth state (user, tokens) needs to be accessible app-wide.
- Learn: `createSlice`, `createAsyncThunk`, `useSelector`, `useDispatch`.
- Note: Context API is simpler but Redux is better for resume.

**Tailwind CSS Advanced (3-4 days) — Easy**
- Why needed: The UI is what people see when judging your project.
- Learn: Flexbox utilities, Grid, responsive prefixes (sm:, md:, lg:), custom config.

**Docker Compose (3-4 days) — Medium**
- Why needed: "It works on my machine" is not good enough; your project must run with one command.
- Learn: `depends_on`, `healthcheck`, named volumes, networks, environment files.

---

### Phase 4: Advanced Features (Week 8-11)

**Kafka + Spring Kafka (7-10 days) — Hard**
- Why needed: Real-time event processing; decoupled notification system.
- Learn in order:
  1. What is Kafka? (Topics, partitions, consumer groups) — 2 days
  2. Spring Kafka producer with KafkaTemplate — 1 day
  3. Spring Kafka consumer with @KafkaListener + acknowledgment — 2 days
  4. Event schema design + error handling — 2 days
- This is the hardest new technology. Don't rush it.
- Resource: Conduktor Kafka course (free), then Spring Kafka official docs.

**WebSocket + STOMP (4-5 days) — Medium**
- Why needed: Live updates without polling.
- Learn: WebSocketMessageBrokerConfigurer, @MessageMapping, SimpMessagingTemplate.
- Frontend: SockJS + @stomp/stompjs library.

**PostgreSQL Advanced (3-4 days) — Medium**
- Learn: EXPLAIN ANALYZE, B-Tree vs GIN indexes, partial indexes, `pg_trgm`.
- Even if you don't implement partitioning now, understand it conceptually.

---

### Phase 5: Production Improvements (Week 12-14)

**ML Service: Python + FastAPI (5-7 days) — Medium**
- Why needed: The prediction feature is the most impressive and differentiating.
- Learn: FastAPI basics, Pydantic models, SQLAlchemy.
- If Python feels like too much: Build a simplified rule-based predictor in Java first, then ML later.

**XGBoost + scikit-learn (10-14 days) — Hard**
- Why needed: The actual ML model.
- Learn in order:
  1. pandas DataFrames, feature engineering — 3 days
  2. scikit-learn: train_test_split, cross-validation, metrics — 3 days
  3. XGBoost: fit, predict, feature importance — 3 days
  4. Model serialization: joblib.dump / load — 1 day
- Resource: Kaggle Learn (free), "Hands-On Machine Learning" book Chapter 2.

**Rate Limiting with Bucket4j (1 day) — Easy**

**Spring Actuator + Monitoring (1-2 days) — Easy**
- Exposes /actuator/health, /actuator/metrics — useful for deployment demos.

---

## 17.3 What to Postpone (Avoid Overengineering)

| Topic | Why Skip For Now |
|-------|-----------------|
| Kubernetes / Helm | Docker Compose is sufficient for portfolio; K8s adds weeks of infrastructure work |
| Service Mesh (Istio) | Overkill until you have actual microservices |
| GraphQL | REST is simpler to implement and explain; GraphQL doesn't add value here |
| gRPC | Only matters when REST becomes a bottleneck; premature optimization |
| Elasticsearch | PostgreSQL full-text search (pg_trgm) is sufficient for train name search |
| Message Tracing (Zipkin/Jaeger) | Nice for production; not needed for portfolio demo |
| CI/CD Pipeline (Jenkins/GitHub Actions) | Add as a nice-to-have in final week, not core |
| OAuth2 / Social Login | JWT is sufficient; OAuth adds complexity without demonstrating different concepts |
| MongoDB | Stick with PostgreSQL; multiple DB technologies add complexity without focus |

---

## 17.4 Technology Priority Matrix

```
ESSENTIAL (Build without these = incomplete project):
  ✅ Spring Security + JWT (auth)
  ✅ Flyway (DB migrations)
  ✅ Bean Validation
  ✅ Redis caching
  ✅ GlobalExceptionHandler
  ✅ Docker Compose
  ✅ React Router
  ✅ Axios + interceptors
  ✅ Tailwind CSS
  ✅ Pagination

IMPORTANT (Significantly increases project value):
  ⭐ Kafka + consumers
  ⭐ WebSocket + STOMP
  ⭐ Redux Toolkit
  ⭐ PostgreSQL indexes + explain analyze
  ⭐ Recharts analytics dashboard

OPTIONAL (Add if time permits, great talking points):
  🔵 ML service (Python + XGBoost)
  🔵 Refresh token rotation
  🔵 Rate limiting (Bucket4j)
  🔵 Multi-stage Docker builds
  🔵 Spring Actuator
  🔵 OpenAPI / Swagger docs

POSTPONE (Not for portfolio phase):
  ⏸ Kubernetes
  ⏸ Elasticsearch
  ⏸ OAuth2
  ⏸ CI/CD pipeline
  ⏸ Distributed tracing
```

---

## 17.5 Realistic Time Estimate

| Phase | Duration | Milestone |
|-------|----------|-----------|
| Phase 1 (MVP Backend) | 2-3 weeks | Working API, Postman tested |
| Phase 2 (Auth + Security) | 1-2 weeks | Login/register, protected routes |
| Phase 3 (Redis + Frontend basics) | 2-3 weeks | React app with search + auth |
| Phase 4 (Kafka + WebSocket) | 2-3 weeks | Real-time updates working |
| Phase 5 (Analytics + ML) | 2-3 weeks | Dashboard + prediction |
| Phase 6 (Docker + Polish) | 1 week | One-command deployment |
| **Total** | **10-15 weeks** | **Production-ready portfolio project** |

*Assuming 3-4 hours/day. Full-time study: 6-8 weeks.*

---

## Final Advice from a Senior Architect

**Build in layers, not breadth.** Don't try to add Kafka, Redis, WebSocket, AND ML all at once. Build one layer, make it work end-to-end, then add the next.

**The demo matters.** A project that runs smoothly in a 5-minute demo is worth more than a project with 20 features that takes 15 minutes to set up. Invest time in the demo experience.

**Document your design decisions.** In the README and in interviews, explain *why* you made choices, not just *what* you built. "I used Redis for live status with 30s TTL because hitting PostgreSQL for 1000 concurrent users every 10s would cause X req/s" is 10x more impressive than "I used Redis for caching."

**Know your bottlenecks.** If an interviewer asks "where would this break?", have a real answer. "The first bottleneck would be the PostgreSQL write throughput for delay_history inserts. I'd address it by async Kafka-based writes and eventual batch inserts."

**Seed realistic data.** 5 trains with 3 stations each is not impressive. Seed 100 real Indian trains, 200 stations. The data realism matters for the demo.
