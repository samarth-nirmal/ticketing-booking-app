# Ticket Booking Platform — Phase-wise Build Plan
*Dec 7, 2026 · @Samarth*

---

## Overview

Build a ticket booking platform (a mini BookMyShow) in 10 phases over about 6–7 weeks, where each phase teaches one core system design concept and leaves a working app.

**The core problem:** when sales open for a popular event, thousands of users try to book the same few hundred seats in the same second. Solving that cleanly needs concurrency control, Redis, Kafka, safe payments and independently scalable services.

### Headline results to prove at the end (with k6 load tests)

- 10,000 concurrent users competing for 100 seats → exactly 100 confirmed bookings, zero double-bookings
- Zero double-charges under retries and duplicate webhooks (idempotency)
- Failed payment → seat released automatically within the hold window (saga)
- Booking service autoscales on Kubernetes under flash-sale load and scales back down
- p99 latency targets measured and published in the README

### Scope (in)
Users and auth, events and venues, seat maps, seat holds, bookings, payments and refunds, notifications, a flash-sale waiting room, observability, Kubernetes, Azure deployment.

### Scope (out)
Real money, recommendation engines, mobile apps, multi-region active-active.

---

## Tech Stack

The stack is .NET 8 + Angular, with everything running locally in Docker and deployed to AKS in the final phase.

| Layer | Technology | What you learn |
|---|---|---|
| Backend services | ASP.NET Core 8 Web API, C# | Clean architecture, minimal APIs, DI, middleware |
| Data access | EF Core 8 + Npgsql, Dapper for hot paths | Migrations, transactions, row locks, optimistic concurrency |
| Database | PostgreSQL 16 (one DB per service) | Isolation levels, indexes, SELECT ... FOR UPDATE |
| Cache and locks | Redis 7 + StackExchange.Redis | TTL holds, SET NX, Lua scripts, sorted sets, rate limiting |
| Messaging | Apache Kafka (KRaft mode) + Confluent.Kafka | Topics, partitions, consumer groups, ordering, DLQs |
| Gateway | YARP reverse proxy | Routing, JWT validation, rate limiting at the edge |
| Auth | ASP.NET Identity + JWT (access + refresh tokens) | Token auth, roles (User, Organizer, Admin) |
| Payments | Stripe test mode (Stripe.net SDK + Payment Element in Angular), plus a local Stripe-shaped mock for chaos tests | Idempotency, webhooks, signature checks, reconciliation |
| Resilience | Polly | Retries with backoff, circuit breakers, timeouts |
| Frontend | Angular 17+ | Seat map UI, waiting room, live booking status |
| Observability | OpenTelemetry, Jaeger, Prometheus, Grafana, Serilog + Seq | Distributed tracing, metrics, structured logs |
| Testing | xUnit, Testcontainers, k6 | Integration tests on real Postgres/Redis/Kafka, load tests |
| Containers | Docker, Docker Compose | Multi-stage builds, networks, volumes |
| Orchestration | Kubernetes (kind locally), Helm | Deployments, Services, probes, HPA, ConfigMaps, Secrets |
| Cloud | AKS, ACR, Azure Database for PostgreSQL, Azure Managed Redis, Event Hubs (Kafka endpoint), Key Vault, App Insights | Managed services, IaC, secrets, monitoring |
| CI/CD and IaC | GitHub Actions, Bicep or Terraform | Build, test, push, deploy; create/destroy env in one command |

---

## Architecture

Five services sit behind one gateway; solid lines are synchronous HTTP calls, dashed lines are Kafka events, and Booking is highlighted because it owns the contended seat inventory.

Only two calls are synchronous: client → gateway → service, and Booking → Catalog for event data (cached, behind a circuit breaker). Everything that spans services (confirming bookings, refunds, emails, seat inventory creation) flows through Kafka, so one service being down delays work instead of failing it.

---

## API Catalog

Six services expose 50 endpoints, all reached through the gateway at `/api/{service}/...`; the Phase column says when each one is built. Every write endpoint that can be retried accepts an `Idempotency-Key` header.

### Identity Service

| Method | Route | Purpose | Auth | Phase |
|---|---|---|---|---|
| POST | /auth/register | Create account (email, password, name, phone) | Public | 1 |
| POST | /auth/login | Return access token (15 min) + refresh token (7 days) | Public | 1 |
| POST | /auth/refresh | Rotate refresh token, issue new access token | Public | 1 |
| POST | /auth/logout | Revoke refresh token | User | 1 |
| GET | /users/me | Current user profile | User | 1 |
| PUT | /users/me | Update profile | User | 1 |
| POST | /users/{id}/roles | Grant Organizer or Admin role | Admin | 4 |
| GET | /.well-known/jwks.json | Public signing keys so other services validate JWTs | Internal | 4 |

### Catalog Service

| Method | Route | Purpose | Auth | Phase |
|---|---|---|---|---|
| POST | /venues | Create venue | Organizer | 1 |
| GET | /venues/{id} | Venue details | Public | 1 |
| POST | /venues/{id}/layout | Define sections, rows, seats and price tiers | Organizer | 1 |
| GET | /venues/{id}/layout | Seat layout (cached in Redis) | Public | 3 |
| POST | /events | Create event (title, venue, start time, sale opens at) | Organizer | 1 |
| PUT | /events/{id} | Update event; invalidates cache, publishes EventUpdated | Organizer | 1 |
| POST | /events/{id}/publish | Make event visible; creates seat inventory in Booking | Organizer | 5 |
| DELETE | /events/{id} | Cancel event; triggers mass refunds via Kafka | Organizer | 6 |
| GET | /events | List and filter (city, date, category), cursor pagination | Public | 1 |
| GET | /events/{id} | Event details (cache-aside in Redis) | Public | 3 |
| GET | /events/{id}/prices | Price tiers for the event | Public | 1 |

### Booking Service

| Method | Route | Purpose | Auth | Phase |
|---|---|---|---|---|
| GET | /events/{id}/seats | Live seat map: available, held, booked | Public | 1 |
| GET | /events/{id}/availability | Counts per price tier (served from Redis counters) | Public | 3 |
| POST | /holds | Hold 1–10 seats for 10 minutes; all-or-nothing | User | 1 |
| GET | /holds/{id} | Hold status and expiry time | User | 3 |
| DELETE | /holds/{id} | Release held seats early | User | 3 |
| POST | /bookings | Turn a hold into a PENDING booking; starts payment saga | User | 1 |
| GET | /bookings/{id} | Booking status (PENDING, CONFIRMED, CANCELLED, EXPIRED) | User | 1 |
| GET | /bookings | My bookings, paginated | User | 1 |
| POST | /bookings/{id}/cancel | Cancel confirmed booking; triggers refund | User | 6 |
| GET | /bookings/{id}/ticket | Ticket with QR payload, signed | User | 6 |
| POST | /tickets/verify | Scan QR at venue; marks ticket used exactly once | Organizer | 6 |
| POST | /admin/concurrency-mode | Switch locking strategy (pessimistic, optimistic, redis) for experiments | Admin | 2 |

### Waiting Room (part of Booking, Phase 7)

| Method | Route | Purpose | Auth | Phase |
|---|---|---|---|---|
| POST | /events/{id}/queue/join | Join the queue; returns position (Redis sorted set) | User | 7 |
| GET | /events/{id}/queue/status | Position, estimated wait, or admission token | User | 7 |
| GET | /events/{id}/queue/stream | Server-sent events pushing position updates | User | 7 |
| POST | /admin/events/{id}/queue/rate | Set admissions per second | Admin | 7 |

### Payment Service

| Method | Route | Purpose | Auth | Phase |
|---|---|---|---|---|
| POST | /payments | Create a Stripe PaymentIntent for a booking; returns its client_secret; requires Idempotency-Key, which is also forwarded to Stripe | User | 6 |
| GET | /payments/{id} | Payment status (PENDING, SUCCEEDED, FAILED, REFUNDED) | User | 6 |
| POST | /webhooks/stripe | Stripe events: verify Stripe-Signature, dedupe by event id, update state | Stripe | 6 |
| POST | /payments/{id}/refunds | Full or partial refund via the Stripe Refunds API; idempotent | Internal | 6 |
| GET | /admin/reconciliation | Mismatches between our ledger and Stripe balance transactions | Admin | 6 |
| POST | /admin/mock-gateway/config | Failure rate, latency, duplicate-webhook rate for chaos tests (local mock only) | Admin | 6 |

### Notification Service

| Method | Route | Purpose | Auth | Phase |
|---|---|---|---|---|
| GET | /notifications | My notifications (in-app inbox) | User | 5 |
| PUT | /notifications/{id}/read | Mark as read | User | 5 |
| PUT | /users/me/preferences | Email, SMS, push opt-ins | User | 5 |
| GET | /admin/dlq | Messages that failed after all retries | Admin | 5 |
| POST | /admin/dlq/{id}/replay | Re-send a dead-lettered message | Admin | 5 |

### Gateway and Platform Endpoints (every service)

| Method | Route | Purpose | Auth | Phase |
|---|---|---|---|---|
| GET | /health/live | Liveness probe: process is up | Internal | 4 |
| GET | /health/ready | Readiness probe: DB, Redis, Kafka reachable | Internal | 4 |
| GET | /metrics | Prometheus metrics | Internal | 7 |
| GET | /swagger | OpenAPI docs per service | Public (dev) | 1 |

---

## Data Model

Each service owns its own Postgres database; no service reads another's tables, it calls the API or consumes events instead.

| Service DB | Table | Key columns | Notes |
|---|---|---|---|
| identity_db | users | id, email (unique), password_hash, name, phone, created_at | Argon2/PBKDF2 hashing via ASP.NET Identity |
| identity_db | user_roles | user_id, role | User, Organizer, Admin |
| identity_db | refresh_tokens | id, user_id, token_hash, expires_at, revoked_at | Rotation + reuse detection |
| catalog_db | venues | id, name, city, address, capacity | |
| catalog_db | venue_seats | id, venue_id, section, row, number, tier | Template copied per event |
| catalog_db | events | id, venue_id, title, category, starts_at, sale_opens_at, status | status: DRAFT, PUBLISHED, CANCELLED |
| catalog_db | price_tiers | id, event_id, tier, price_paise | Money as integer paise, never float |
| booking_db | event_seats | id, event_id, seat_label, tier, status, hold_id, version | The contended row; version for optimistic locking; unique (event_id, seat_label) |
| booking_db | holds | id, user_id, event_id, expires_at, status | ACTIVE, CONVERTED, EXPIRED, RELEASED |
| booking_db | bookings | id, user_id, event_id, hold_id (unique), total_paise, status, created_at | Unique hold_id makes "one booking per hold" a DB rule |
| booking_db | booking_items | booking_id, event_seat_id, price_paise | |
| booking_db | outbox | id, aggregate_id, type, payload_json, created_at, published_at | Transactional outbox (Phase 5) |
| booking_db | processed_messages | consumer, message_id | Inbox for idempotent consumers |
| payment_db | payments | id, booking_id (unique), amount_paise, currency, status, stripe_payment_intent_id (unique) | State machine enforced in code + check constraint |
| payment_db | idempotency_keys | key, user_id, request_hash, response_json, status, expires_at | Same key + same body = cached response; different body = 422 |
| payment_db | refunds | id, payment_id, amount_paise, status, stripe_refund_id (unique) | |
| payment_db | ledger_entries | id, payment_id, type, amount_paise, created_at | Append-only; source for reconciliation |
| payment_db | webhook_events | stripe_event_id (unique), type, payload, received_at, processed_at | Dedupes duplicate webhooks |
| payment_db | outbox, processed_messages | as in booking_db | |
| notification_db | notifications | id, user_id, channel, template, payload, status, attempts | |
| notification_db | preferences | user_id, email, sms, push | |

### Redis Keys (Phase 3 onward)

| Key pattern | Type | TTL | Purpose |
|---|---|---|---|
| seat:{eventId}:{seatLabel} | String (SET NX) | 10 min | Seat hold lock, value = holdId |
| avail:{eventId}:{tier} | Integer | none | Fast availability counters (DECRBY in Lua) |
| cache:event:{id} | String (JSON) | 5 min | Cache-aside for event details |
| cache:layout:{venueId} | String (JSON) | 1 hour | Seat layout cache |
| rl:{userId}:{route} | Sorted set | 1 min | Sliding-window rate limiter |
| queue:{eventId} | Sorted set | event end | Waiting room, score = join time |
| admit:{eventId}:{userId} | String | 10 min | Admission token from the waiting room |
| lock:job:{name} | String (SET NX) | 30 s | Distributed lock so only one pod runs a scheduled job |

---

## Kafka Topics and Events

Services talk asynchronously through 7 topics; every message is keyed so that all events for one booking (or one event) land on the same partition and stay in order.

| Topic | Key | Events | Producer | Consumers | Partitions |
|---|---|---|---|---|---|
| catalog.events | eventId | EventPublished, EventUpdated, EventCancelled | Catalog | Booking (create seat inventory, mass cancel), Notification | 6 |
| booking.events | bookingId | BookingCreated, BookingConfirmed, BookingCancelled, BookingExpired, HoldExpired | Booking | Payment, Notification | 12 |
| payment.events | bookingId | PaymentSucceeded, PaymentFailed, RefundIssued, RefundFailed | Payment | Booking, Notification | 12 |
| notification.requests | userId | SendEmail, SendSms | Any service | Notification | 6 |
| *.retry.5s, *.retry.1m | same | Failed messages waiting for a retry | Consumers | Same consumer, delayed | 6 |
| *.dlq | same | Messages that failed every retry | Consumers | Admin replay endpoint | 3 |
| analytics.clicks (optional) | eventId | SeatMapViewed, QueueJoined | Gateway | Analytics consumer | 6 |

### Event Envelope (every message)

```json
{
  "messageId": "uuid",
  "type": "BookingCreated",
  "version": 1,
  "occurredAt": "2026-12-07T10:00:00Z",
  "correlationId": "trace id from OpenTelemetry",
  "payload": { "bookingId": "...", "userId": "...", "amountPaise": 49900 }
}
```

### Rules to follow everywhere

- Producers write to the outbox table in the same DB transaction; a background relay publishes to Kafka (no dual writes).
- Producers use `acks=all` and idempotence enabled.
- Consumers commit offsets only after processing and record `messageId` in `processed_messages`, so a redelivered message is skipped (at-least-once delivery + idempotent handling = effectively once).
- Schema changes add fields only; a breaking change gets a new version.

---

## Repo Structure

One monorepo keeps every service, the shared building blocks, infrastructure and docs together, so an interviewer can clone it and run `docker compose up`.

```
ticketing/
├── src/
│   ├── Gateway/                     # YARP, JWT validation, rate limiting
│   ├── Services/
│   │   ├── Identity/
│   │   │   ├── Identity.Api/        # endpoints, middleware
│   │   │   ├── Identity.Application/# use cases, validators
│   │   │   ├── Identity.Domain/     # entities, rules
│   │   │   └── Identity.Infrastructure/ # EF Core, Redis, Kafka
│   │   ├── Catalog/   (same 4 projects)
│   │   ├── Booking/   (same 4 projects)
│   │   ├── Payment/   (same 4 projects + MockGateway/)
│   │   └── Notification/ (same 4 projects)
│   ├── BuildingBlocks/
│   │   ├── Messaging/               # Kafka producer/consumer, outbox relay, inbox
│   │   ├── Observability/           # OpenTelemetry, Serilog setup
│   │   └── Contracts/               # shared event records
│   └── Web/                         # Angular app
├── tests/
│   ├── Booking.IntegrationTests/    # Testcontainers: Postgres, Redis, Kafka
│   ├── Payment.IntegrationTests/
│   └── load/                        # k6 scripts
├── deploy/
│   ├── docker-compose.yml
│   ├── docker-compose.observability.yml
│   ├── helm/                        # one chart per service + umbrella chart
│   └── infra/                       # Bicep or Terraform for Azure
├── docs/
│   ├── DESIGN.md                    # requirements, estimates, trade-offs
│   ├── adr/                         # one file per architecture decision
│   └── diagrams/
├── .github/workflows/               # CI/CD
└── README.md                        # how to run, results, screenshots
```

> Phases 1–3 run as one monolith (`src/Monolith/Ticketing.Api`) with Identity, Catalog and Booking as modules inside it; Phase 4 moves each module into its own service folder above.

---

## Phase 0 — Setup (2 days)

**Goal:** a machine and repo where `docker compose up` starts Postgres, Redis and Kafka, and CI runs on every push.

**Learn:** Docker basics (images, containers, volumes, networks), Docker Compose, Git branching, GitHub Actions basics.

**Tasks:**
- [ ] Install .NET 8 SDK, Node 20 + Angular CLI, Docker Desktop (WSL 2 backend on Windows), k6, VS Code or Rider
- [ ] Create the GitHub repo with the folder structure above, `.gitignore`, `.editorconfig`, `Directory.Build.props` (nullable on, warnings as errors)
- [ ] Write `deploy/docker-compose.yml` with Postgres 16, Redis 7, Kafka (KRaft, single broker), Kafka UI, Redis Insight, pgAdmin
- [ ] Add health checks to each container so dependent services wait for them
- [ ] GitHub Actions workflow: restore, build, run unit tests on every push and PR
- [ ] Start `docs/DESIGN.md`: functional requirements, non-functional requirements, capacity estimates (see below)

**Capacity estimates to write in DESIGN.md:** assume 1M monthly users, a flash sale of 50,000 users for 5,000 seats in the first minute; work out peak requests per second, holds per second, Kafka messages per second and DB size per year. Interviewers love seeing this math.

**Done when:** a fresh clone + `docker compose up` gives you all infra in under 2 minutes, and CI is green.

---

## Phase 1 — Monolith and the Race Condition (5 days)

**Goal:** a working booking app in one service, plus a test that proves the naive version double-books seats under concurrency.

**Learn:** ASP.NET Core Web API, EF Core migrations, JWT auth, clean architecture layers, transactions, what a race condition actually looks like.

**APIs built:** Identity (`/auth/*`, `/users/me`), Catalog (venues, layout, events, prices, list and details), Booking (`/events/{id}/seats`, `POST /holds`, `POST /bookings`, `GET /bookings`, `GET /bookings/{id}`). Payment is faked: a booking is CONFIRMED immediately.

**Tasks:**
- [ ] Create `Ticketing.Api` with modules Identity, Catalog, Booking; global exception middleware returning RFC 7807 problem details
- [ ] EF Core entities + migrations for users, venues, events, price_tiers, event_seats, holds, bookings, booking_items
- [ ] JWT login with access + refresh tokens; role-based authorization policies
- [ ] Seed script: 1 venue with 500 seats in 3 tiers, 1 event
- [ ] Implement `POST /holds` the naive way: read seats, check `status == AVAILABLE`, update to `HELD`, save
- [ ] FluentValidation on every request; Swagger with JWT support
- [ ] Integration test with Testcontainers: 500 parallel tasks try to hold the same seat
- [ ] Record the result: more than one hold succeeds for one seat — this is the bug the next phase fixes
- [ ] Minimal Angular app: login, event list, seat map grid, "my bookings"

**Done when:** the app works end to end for one user, and the concurrency test fails reliably (and you can explain why: check-then-act with no lock, both requests read AVAILABLE before either writes).

> **Interview talking point:** "I deliberately built the naive version first and wrote a test that reproduces the double-booking, so every fix after that is measured against a real failure."

---

## Phase 2 — Fixing Double-Booking: Locking Strategies (4 days)

**Goal:** make the Phase 1 test pass with three different strategies, benchmark them, and write down when to use each.

**Learn:** pessimistic vs optimistic concurrency, transaction isolation levels, deadlocks and lock ordering, unique constraints as a last line of defence.

**APIs built:** `POST /admin/concurrency-mode` to switch strategy at runtime for experiments.

**Tasks:**
- [ ] **Strategy A — pessimistic:** one transaction, `SELECT ... FROM event_seats WHERE id = ANY(@ids) ORDER BY id FOR UPDATE`, then update. Sorting by id prevents deadlocks when two users want overlapping seats.
- [ ] **Strategy B — optimistic:** add `version` column as EF Core concurrency token; `UPDATE ... WHERE id = @id AND version = @v`; on `DbUpdateConcurrencyException` return 409 Conflict (no retry: the seat is taken)
- [ ] **Strategy C — atomic conditional update:** `UPDATE event_seats SET status='HELD', hold_id=@h WHERE id = ANY(@ids) AND status='AVAILABLE'`; if rows affected ≠ seats requested, roll back
- [ ] Add the safety net: unique index on `bookings.hold_id` and a check that a seat can belong to only one active hold
- [ ] Make multi-seat holds all-or-nothing inside one transaction
- [ ] Run the 500-task test against each strategy: confirm exactly 1 success per seat
- [ ] Benchmark with k6 (low contention: users pick random seats; high contention: everyone wants the same 10 seats); record throughput and p95/p99
- [ ] Write ADR `docs/adr/001-seat-locking.md` with the results table and the choice

**Done when:** all three strategies pass the test, and the ADR explains the trade-off (pessimistic = simple and safe but holds DB locks; optimistic = great at low contention, many 409s at high contention; Redis in Phase 3 = takes the pressure off the DB).

> **Interview talking point:** the benchmark numbers for each strategy under low and high contention.

---

## Phase 3 — Redis: Holds, Caching, Rate Limiting (5 days)

**Goal:** move seat holds, hot reads and rate limiting into Redis so Postgres only sees confirmed work.

**Learn:** Redis data structures, TTL, SET NX, Lua scripts for atomic multi-key operations, cache-aside and cache invalidation, distributed locks and their limits, sliding-window rate limiting.

**APIs built:** `GET /holds/{id}`, `DELETE /holds/{id}`, `GET /events/{id}/availability`, cached `GET /events/{id}` and `GET /venues/{id}/layout`.

**Tasks:**
- [ ] Seat holds in Redis: one Lua script checks every `seat:{eventId}:{label}` key and sets all of them with `NX` + 10-minute TTL, or none (all-or-nothing, atomic)
- [ ] Availability counters `avail:{eventId}:{tier}` decremented in the same Lua script
- [ ] Write the hold to Postgres after Redis succeeds; Postgres stays the source of truth for bookings
- [ ] Hold expiry: a background `HostedService` finds expired holds, releases seats and restores counters; guard it with `lock:job:hold-expiry` so only one instance runs it
- [ ] Release script that deletes a seat key only if its value still equals your `holdId` (never delete someone else's hold)
- [ ] Cache-aside for event details and layouts; delete the cache key on update; add jitter to TTLs to avoid a cache stampede
- [ ] Sliding-window rate limiter (sorted set per user + route): e.g. 5 hold attempts per user per minute, return 429 with `Retry-After`
- [ ] Decide and document what happens if Redis is down: holds fail closed (503), event reads fall back to Postgres
- [ ] Re-run Phase 2 benchmarks with Redis holds and compare

**Done when:** the 500-task test passes with Redis holds, cache hit ratio is visible in logs, rate limiter returns 429s under abuse, and ADR 002 covers Redis failure behaviour.

> **Interview talking point:** why a Redis lock alone is not enough (no fencing, failover can lose keys), and why Postgres constraints still back it up.

---

## Phase 4 — Microservices, Gateway and Docker Compose (5 days)

**Goal:** split the monolith into Identity, Catalog and Booking services behind a YARP gateway, each with its own database and container.

**Learn:** service boundaries (bounded contexts), database-per-service, synchronous calls between services and their failure modes, API gateway patterns, multi-stage Dockerfiles, container networking, health checks.

**APIs built:** gateway routes for every service, `/health/live` and `/health/ready` everywhere, `/.well-known/jwks.json`, `POST /users/{id}/roles`.

**Tasks:**
- [ ] Move each module into `src/Services/<Name>/` with its own 4 projects and its own Postgres database (separate DBs in one Postgres container is fine locally)
- [ ] Identity signs JWTs with an RSA key; other services validate using the JWKS endpoint (no shared secret)
- [ ] YARP gateway: route `/api/identity/*`, `/api/catalog/*`, `/api/booking/*`; validate JWT; apply the Redis rate limiter at the edge; add a correlation id header
- [ ] Booking needs event and price data: call Catalog over HTTP with `HttpClientFactory` + Polly (timeout 2 s, 3 retries with jittered backoff, circuit breaker after 5 failures)
- [ ] Cache Catalog responses inside Booking so a Catalog outage does not stop bookings for already-loaded events
- [ ] Multi-stage `Dockerfile` per service (SDK image to build, aspnet runtime image to run, non-root user)
- [ ] Extend `docker-compose.yml`: all services + gateway + Angular (served by nginx), `depends_on` with health conditions
- [ ] Write ADR 003: service boundaries, and what is deliberately synchronous vs asynchronous

**Done when:** `docker compose up` runs the full system, the Angular app works through the gateway only, and stopping the Catalog container degrades gracefully instead of crashing Booking.

> **Interview talking point:** why these boundaries (Booking owns inventory because it owns the contended write), and the cost you accepted (no cross-service joins, eventual consistency).

---

## Phase 5 — Kafka, the Booking Saga and the Outbox (6 days)

**Goal:** connect services with events so a booking moves `PENDING → CONFIRMED` or `CANCELLED` without any service calling another synchronously, and no event is ever lost.

**Learn:** topics, partitions, keys and ordering, consumer groups and rebalancing, offsets and delivery guarantees, the dual-write problem, transactional outbox, idempotent consumers (inbox), choreography-based saga, retry topics and dead-letter queues.

**APIs built:** `POST /events/{id}/publish` (now async via Kafka), Notification service (`/notifications`, read flag, preferences, `/admin/dlq`, replay).

**Tasks:**
- [ ] Add a `BuildingBlocks/Messaging` library: typed producer, consumer base class with inbox dedupe, envelope (`messageId`, `type`, `version`, `correlationId`)
- [ ] Create the 7 topics from the Kafka table with a startup script; key messages as listed
- [ ] Outbox: write the event row in the same EF Core transaction as the state change; a relay `BackgroundService` polls unpublished rows, publishes with `acks=all`, marks them published
- [ ] Booking saga (choreography): `BookingCreated` → Payment (stub for now: random success/failure) → `PaymentSucceeded` confirms booking, `PaymentFailed` or hold expiry cancels it and releases seats
- [ ] Saga timeout: a booking still `PENDING` after the hold expires is cancelled by Booking, and a late `PaymentSucceeded` triggers an automatic refund
- [ ] Catalog publishes `EventPublished`; Booking consumes it to create `event_seats` and Redis counters
- [ ] Notification service: consume booking and payment events, render email templates, send via MailHog/Papercut locally (SendGrid or Azure Communication Services later)
- [ ] Retries: on failure publish to `*.retry.5s`, then `*.retry.1m`, then `*.dlq`; replay from the admin endpoint
- [ ] Chaos test: kill the Booking container mid-saga, restart it, verify the booking still completes and no event is processed twice

**Done when:** the saga completes or compensates correctly in all paths, the chaos test passes, and the saga is drawn as a sequence diagram in `docs/diagrams/`.

> **Interview talking point:** the dual-write problem and why the outbox solves it; at-least-once delivery + idempotent consumers = effectively-once processing.

---

## Phase 6 — Payments Done Properly (6 days)

**Goal:** a Payment service that never double-charges, survives duplicate and out-of-order webhooks, supports refunds, and can prove its books balance.

**Learn:** Stripe PaymentIntents and client-side confirmation, keeping card data out of your servers (PCI scope), idempotency keys end to end, payment state machines, webhook signature verification, handling timeouts with unknown outcomes, refunds and compensation, append-only ledgers, reconciliation, storing money as integers (paise).

**APIs built:** all Payment endpoints, `POST /bookings/{id}/cancel`, `DELETE /events/{id}` (mass refunds), `GET /bookings/{id}/ticket`, `POST /tickets/verify`.

### Stripe Payment Flow

1. User clicks Pay → Angular calls `POST /payments` with an `Idempotency-Key`.
2. Payment service creates a `PaymentIntent` (amount in paise, currency INR, metadata `bookingId`) with the same key forwarded to Stripe, stores it as `PENDING`, returns the `client_secret`.
3. Angular confirms the payment with the Stripe Payment Element; card details go straight to Stripe and handle 3D Secure.
4. Stripe sends `payment_intent.succeeded` or `payment_intent.payment_failed` to `/webhooks/stripe`.
5. Payment service verifies the signature, dedupes the event, updates state and writes `PaymentSucceeded` or `PaymentFailed` to the outbox; the saga takes it from there.
6. The browser redirect only shows "processing"; the webhook is the source of truth.

> **Stripe account:** Stripe is invite-only for new accounts in India. Try signing up for a test-mode sandbox first; if it is blocked, build against the local Stripe-shaped mock behind `IPaymentProvider` and the official `stripe-mock` server, so the code stays the same.

**Tasks:**
- [ ] Stripe account in test mode only; secret key in .NET user-secrets locally (Key Vault in Phase 9); never commit keys
- [ ] `IPaymentProvider` interface with two implementations: `StripePaymentProvider` (Stripe.net) and `MockPaymentProvider` (local container mimicking Stripe's PaymentIntent and webhook shapes, with configurable failure rate, latency, timeouts and duplicate webhooks)
- [ ] Idempotency middleware: store key + request hash; same key + same body returns the stored response; same key + different body returns 422; in-flight duplicate returns 409
- [ ] Payment state machine: `PENDING → SUCCEEDED / FAILED`; `SUCCEEDED → REFUNDED` (full or partial); reject every other transition
- [ ] Angular checkout page with the Stripe Payment Element using the `client_secret`
- [ ] Webhook endpoint `/webhooks/stripe`: verify with `EventUtility.ConstructEvent` and the webhook signing secret, insert into `webhook_events` (unique `stripe_event_id`), handle `payment_intent.succeeded`, `payment_intent.payment_failed` and `charge.refunded`, return 200 fast
- [ ] Handle out-of-order and duplicate events: check current state before applying, ignore events that would move state backwards
- [ ] Local webhooks with the Stripe CLI: `stripe listen --forward-to localhost:5000/api/payment/webhooks/stripe`, and `stripe trigger payment_intent.succeeded` to fire test events
- [ ] Test with Stripe test cards: `4242 4242 4242 4242` succeeds, `4000 0000 0000 0002` is declined, `4000 0025 0000 3155` requires 3D Secure
- [ ] Timeout on a Stripe call: retry with the same idempotency key (Stripe returns the original result instead of charging again); if still unknown, keep `PENDING` and let the webhook or a status-poll job resolve it
- [ ] Ledger: write an entry for every charge and refund in the same transaction as the state change
- [ ] Reconciliation job (nightly + on demand): compare the ledger with Stripe balance transactions, report mismatches at `/admin/reconciliation`
- [ ] Refund flow via Kafka: cancellation or event cancel → Stripe Refunds API (idempotency key = refund id) → `RefundIssued` → Booking releases seats, Notification emails the user
- [ ] Signed tickets: QR payload = `bookingId + seat + HMAC`; `/tickets/verify` uses an atomic update so a ticket is scanned once
- [ ] Chaos test against the mock provider: 20% failure, 10% duplicate webhooks, random timeouts; 1,000 bookings; check zero double-charges and ledger = bookings
- [ ] Happy-path end-to-end test against real Stripe test mode

**Done when:** the chaos test passes and reconciliation reports zero mismatches.

> **Interview talking point:** "What happens if the user double-clicks Pay, the network times out, and the webhook arrives twice?" You walk through each guard.

---

## Phase 7 — Flash Sale, Observability and Load Testing (6 days)

**Goal:** survive 10,000 users arriving in the same second, see exactly what happens inside the system while it does, and publish the numbers.

**Learn:** virtual waiting rooms and admission control, backpressure, server-sent events, distributed tracing, RED metrics (rate, errors, duration), structured logging, load-test design, finding bottlenecks.

**APIs built:** waiting room (`/queue/join`, `/queue/status`, `/queue/stream`, admin rate), `/metrics` on every service.

**Tasks:**
- [ ] Waiting room: users join a Redis sorted set when sale opens; a worker admits N users per second by issuing `admit:{eventId}:{userId}` tokens; the gateway rejects `POST /holds` without a valid token for flash-sale events
- [ ] Push queue position to Angular with server-sent events; show estimated wait time
- [ ] OpenTelemetry in every service (ASP.NET Core, HttpClient, EF Core, Redis, Kafka) exporting to Jaeger; correlation id carried through Kafka headers
- [ ] Prometheus metrics: request rate, error rate, latency histograms, holds succeeded/rejected, Kafka consumer lag, cache hit ratio
- [ ] Grafana dashboard "Flash sale" with those panels; Serilog to Seq for searchable logs
- [ ] k6 scenarios: (1) browse-heavy normal day, (2) flash sale 10,000 virtual users for 100 seats, (3) payment chaos, (4) soak test 30 minutes
- [ ] Find and fix at least two bottlenecks (likely: DB connection pool size, N+1 queries on the seat map, missing index on `event_seats(event_id, status)`)
- [ ] Verify invariants after each run with a SQL script: bookings = seats sold, no seat in two bookings, payments = ledger
- [ ] Put results, Grafana screenshots and a Jaeger trace of one booking in the README

**Done when:** the flash-sale scenario ends with exactly 100 confirmed bookings, zero invariant violations, and published p95/p99 numbers.

> **Interview talking point:** show the Jaeger trace of one booking crossing gateway → Booking → Kafka → Payment → Kafka → Booking → Notification, and explain one bottleneck you found and fixed.

---

## Phase 8 — Kubernetes Locally (5 days)

**Goal:** run the whole platform on a local Kubernetes cluster with Helm, autoscale Booking under flash-sale load, and deploy new versions with zero downtime.

**Learn:** pods, Deployments, Services, Ingress, ConfigMaps, Secrets, liveness and readiness probes, resource requests and limits, Horizontal Pod Autoscaler, rolling updates, graceful shutdown, Helm charts and values files.

**APIs built:** none new; probes use `/health/live` and `/health/ready`.

**Tasks:**
- [ ] Create a kind cluster (3 nodes) with an NGINX ingress controller
- [ ] Run Postgres, Redis and Kafka in the cluster with Bitnami Helm charts (dev only; managed services in Phase 9)
- [ ] One Helm chart per service (Deployment, Service, ConfigMap, Secret, HPA) + an umbrella chart for the whole platform; `values-local.yaml` and `values-azure.yaml`
- [ ] Probes: readiness fails until DB/Redis/Kafka are reachable, so no traffic hits a pod that is not ready
- [ ] Resource requests/limits for each service; HPA on Booking: 2–10 replicas at 60% CPU
- [ ] Graceful shutdown: handle SIGTERM, stop consuming Kafka, finish in-flight requests within the 30 s grace period
- [ ] Kafka consumers: confirm partitions rebalance across Booking replicas as they scale
- [ ] Rolling update with `maxUnavailable: 0`; run k6 during an upgrade and confirm zero failed requests
- [ ] Kill a Booking pod mid-flash-sale; confirm the saga still completes and invariants hold
- [ ] Install Prometheus + Grafana with the `kube-prometheus-stack` chart and reuse the Phase 7 dashboard

**Done when:** `helm install` brings up the platform, the flash-sale test scales Booking up and back down, and a rolling deploy causes zero errors.

> **Interview talking point:** a screen recording of HPA adding pods during the flash sale, with Grafana showing latency staying flat.

---

## Phase 9 — Azure Deployment and CI/CD (5 days)

**Goal:** deploy the same Helm charts to AKS backed by managed Azure services, with one command to create the environment and one to destroy it.

**Learn:** infrastructure as code, managed identities, secret management, container registries, CI/CD pipelines, cloud cost control, the trade-off between self-hosted and managed services.

**APIs built:** none new.

### Azure Mapping

| Local | Azure |
|---|---|
| kind cluster | AKS (Azure Kubernetes Service) |
| Local images | Azure Container Registry (ACR) |
| Postgres container | Azure Database for PostgreSQL — Flexible Server |
| Redis container | Azure Managed Redis (not the retiring Azure Cache for Redis) |
| Kafka container | Azure Event Hubs, Kafka endpoint (config change only) |
| Kubernetes Secrets | Azure Key Vault via the Secrets Store CSI driver + workload identity |
| Jaeger / Prometheus | Application Insights + Azure Monitor (OpenTelemetry exporter) |
| NGINX ingress | Application Gateway for Containers or NGINX ingress on AKS |
| MailHog | Azure Communication Services Email |

**Tasks:**
- [ ] Write Bicep or Terraform for: resource group, AKS, ACR, Postgres Flexible Server, Managed Redis, Event Hubs namespace, Key Vault, Log Analytics + App Insights
- [ ] Workload identity so pods read Key Vault with no secrets in config
- [ ] Point Kafka clients at the Event Hubs Kafka endpoint via `values-azure.yaml`; check which Kafka features your code uses are supported
- [ ] GitHub Actions: on PR build + test (Testcontainers); on merge to main build images, push to ACR, `helm upgrade` to AKS; use OIDC federation, no stored Azure passwords
- [ ] Optional comparison: move notifications to Azure Service Bus and write ADR 004 on Kafka vs Service Bus
- [ ] Run the flash-sale k6 test against AKS and add cloud numbers to the README
- [ ] Set a budget alert; `terraform destroy` (or delete the resource group) after recording the demo

**Done when:** a pipeline run deploys to AKS, the live demo works, results are recorded, and the environment is torn down.

> **Interview talking point:** which pieces you'd keep self-hosted vs managed, and why the code didn't change when Kafka became Event Hubs.

---

## Interview Showcase

The 10 phases add up to 49 working days, about 7 weeks full-time or 12–14 weeks at 3–4 hours a day; Phases 1–7 alone already make a strong portfolio piece if time runs short.

### Showcase Checklist

- [ ] README opens with the headline results, a 2-minute demo video and the architecture diagram
- [ ] `docker compose up` works from a fresh clone, with seeded data and a demo login
- [ ] `docs/DESIGN.md`: requirements, capacity estimates, architecture, data model, trade-offs, "what I'd change at 100x scale"
- [ ] At least 4 ADRs: seat locking, Redis failure behaviour, service boundaries, Kafka vs Service Bus
- [ ] Load-test results table and Grafana screenshots
- [ ] Jaeger trace screenshot of one booking across all services
- [ ] Sequence diagrams for the booking saga and the payment/refund flow
- [ ] CI badge green; test coverage on Booking and Payment domain logic

### Questions This Project Prepares You to Answer

1. How do you stop two users booking the same seat? *(Phase 2–3)*
2. What happens if Redis goes down mid-sale? *(Phase 3)*
3. How do you keep the database and Kafka consistent? *(Phase 5: outbox)*
4. How do you guarantee a user is never charged twice? *(Phase 6: idempotency + webhook dedupe)*
5. A payment succeeds after the hold expired. Now what? *(Phase 5–6: saga timeout + auto refund)*
6. How do you handle 10,000 users at once? *(Phase 7: waiting room + admission control)*
7. How do you scale the Booking service, and what happens to Kafka consumers? *(Phase 8: HPA + rebalancing)*
8. Why microservices here, and what did they cost you? *(Phase 4 ADR)*
9. How would you take this to multiple regions? *(DESIGN.md: 100x section)*
10. How do you debug a slow booking in production? *(Phase 7: tracing + metrics)*
