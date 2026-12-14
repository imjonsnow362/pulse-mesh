# PulseStream: detailed notes

Written for someone new to Spring Boot, Kafka, Redis, Prometheus, Grafana, Docker and Kubernetes.
Read it top to bottom once, then use it as a reference. All paths are from the project root.

## Contents

1. [The basics](#1-the-basics)
2. [What PulseStream is](#2-what-pulsestream-is)
3. [Monolith, microservices, or what?](#3-monolith-microservices-or-what)
4. [The restaurant](#4-the-restaurant)
5. [Kafka, and how Spring Boot connects to it](#5-kafka-and-how-spring-boot-connects-to-it)
6. [Multithreading: cooks and stoves](#6-multithreading-cooks-and-stoves)
7. [The backend, class by class](#7-the-backend-class-by-class)
8. [Redis, PostgreSQL and the API](#8-redis-postgresql-and-the-api)
9. [Failure scenarios](#9-failure-scenarios)
10. [Monitoring](#10-monitoring)
11. [The frontend](#11-the-frontend)
12. [Infrastructure](#12-infrastructure)
13. [How to run it](#13-how-to-run-it)
14. [Known limits](#14-known-limits)
15. [Glossary](#15-glossary)

---

## 1. The basics

### Client, server, API

- A **client** asks for something (your browser).
- A **server** is a program that waits for requests and answers them.
- An **API** is the list of requests a server understands. `POST /api/orders` means "here is a new order".
- **HTTP status codes** are the short answer: `200` OK, `202` accepted (will be done later), `400` your
  request is wrong, `429` too many requests, `503` cannot serve right now.
- A **port** is a numbered door on a computer. The backend listens on `8080`, the dashboard on `3000`.

### Spring Boot

Spring Boot is a Java framework that does the plumbing of a server so you write only the business rules.

| Idea | Meaning | Example here |
|---|---|---|
| **Bean** | An object Spring creates and manages | `OrderService` |
| **Dependency injection** | Spring passes a bean what it needs through its constructor | `OrderService` receives an `EventPublisher` |
| **Annotation** | A label that tells Spring what a class or method is | `@RestController`, `@Service`, `@KafkaListener` |
| **`application.yml`** | The settings file | ports, Kafka address, database address |
| **Profile** | A named set of beans and settings you switch on | `standalone` |
| **Actuator** | Built-in health and metrics pages | `/actuator/health`, `/actuator/prometheus` |

Settings can be overridden by **environment variables**. `SPRING_KAFKA_BOOTSTRAP_SERVERS` overrides
`spring.kafka.bootstrap-servers`. That is how the same program runs on your laptop and inside Docker.

### Why a queue

Without a queue, the server that receives an order must also finish it before answering. If 500 orders
arrive at once, or the payment service is slow, customers wait or get errors.

With a queue, receiving and processing are separate. The receiver stores the order in the queue and
answers straight away. Workers take orders from the queue at their own speed. The price is that "accepted"
no longer means "done".

---

## 2. What PulseStream is

A playground order system. You send fake orders, watch them flow live, and break things on purpose.
No real payment or money is involved.

```
                 POST orders / scenarios
   Dashboard  ─────────────────────────────►  producer-api ──►  Kafka "orders" (6 partitions)
  (Next.js)   ◄─────────────────────────────     │                        │
                 live telemetry (SSE, 1/s)        │                        ▼
                                                  ▼                  stream-consumer
                                                Redis  ◄───────────►  (payment + breaker)
                                                                     │              │
                                                                     ▼              ▼
                                                                PostgreSQL     Kafka "orders.dlq"
```

| Folder | What is in it |
|---|---|
| `backend/` | Java 21, Spring Boot 3.5.16, built with Maven |
| `frontend/` | The dashboard: Next.js, TypeScript, Tailwind |
| `infra/` | Docker Compose, Helm chart, Kubernetes files, Prometheus and Grafana settings |
| `.github/workflows/` | Automated checks on GitHub |
| `render.yaml` | Hosting description for Render |

---

## 3. Monolith, microservices, or what?

**Monolith:** one program does everything. Simple to run and debug. To scale one part you copy the whole
thing.

**Microservices:** several small programs, each with one job, that talk over the network. Each can be
deployed and scaled on its own. More moving parts and more ways to fail.

**This project is event-driven, in a microservices style.**

- `producer-api` and `stream-consumer` are separate programs with separate containers.
- They never call each other. They communicate through messages in Kafka. That is what "event-driven"
  means.
- You can run more consumers without touching the API.

It is **not strict microservices**, and you should say so if asked:

- Both use the **same database**. The consumer writes dead letters and the API reads them.
- Both share the **`common`** library.
- Strict microservices give each service its own data.

There is also **`standalone-app`**: the same code packed into **one program** (a monolith), so the demo fits
on one small free server. It has two modes, chosen by a Spring profile:

| Spring profile | Kafka, Redis, database | Use |
|---|---|---|
| `standalone` (default) | In-memory versions, and H2 | A demo that needs nothing else |
| `cloud` | Real ones, rented free from Aiven, Upstash and Neon | The Render deployment (section 12) |

Being able to do both comes from "ports and adapters" (section 7).

---

## 4. The restaurant

| In the restaurant | In the project | Why it exists |
|---|---|---|
| Customer | You, using the dashboard | Places orders |
| Menu and order pad | The API (`POST /api/orders`) | The only way to ask for something |
| Waiter | `producer-api` | Checks the order and hands it to the kitchen |
| Doorman who limits crowding | Rate limiter | One table cannot order 500 things at once |
| "Did I already write this down?" | Idempotency key | A double click does not cook two meals |
| Ticket rail, split into 6 sections | Kafka topic `orders` with 6 partitions | Holds tickets until a cook is free |
| A kitchen | One `stream-consumer` program | A place where cooks work |
| A cook at one stove | One consumer thread | Works one ticket at a time |
| The team of kitchens | Consumer group | Splits the rail sections between them |
| The clip showing which tickets are done | Offset | Nobody redoes finished work |
| Tickets still waiting | Consumer lag | Is the kitchen falling behind? |
| Outside supplier the cook phones | Payment gateway (pretend) | Can become slow |
| "Stop phoning them for a moment" | Circuit breaker | Do not stand holding a dead line |
| Sticky notes on the wall | Redis | Quick, temporary memory |
| Account book | PostgreSQL | The permanent record |
| Tray of problem tickets | `orders.dlq` and table `dead_letters` | Bad orders are set aside, not lost |
| Kitchen's counters on the wall | Telemetry in Redis | Feeds your live dashboard |
| Manager noting figures every few seconds | Prometheus | History of numbers |
| Manager's charts | Grafana | Makes the history readable |
| Following one ticket with a stopwatch | Tracing (Jaeger) | Where did the time go? |

### One order, as a restaurant scene

1. You tell the waiter your order.
2. The doorman checks you have not ordered more than 25 times in the last 10 seconds.
3. The waiter checks the order is complete: who, how much, which currency.
4. If you gave a reference number seen before, the waiter says "already ordered" and returns the same number.
5. The waiter clips the ticket on a section of the rail and tells you "accepted". The food is **not** cooked
   yet.
6. The cook responsible for that section takes the ticket.
7. The cook checks the sticky notes: already cooked? If so, the ticket is skipped.
8. The cook phones the supplier (payment).
9. The cook writes it in the account book, sticks a note "done", and clips the ticket as finished.

### When things go wrong

- **Rush hour (burst):** the rail fills, cooks work through it, nothing is lost.
- **A ticket that always burns the dish (failing poison):** the cook tries four times with longer pauses,
  then puts it in the problem tray. While retrying, the tickets behind it in that section wait.
- **A scribbled, unreadable ticket (malformed poison):** straight to the tray. Trying again cannot help.
- **The supplier is slow (latency):** the cook stops phoning for a few seconds and marks orders "pay later"
  (`DEFERRED`).

---

## 5. Kafka, and how Spring Boot connects to it

### Kafka from zero

Kafka is a server that stores **messages** in order, like a logbook that is only appended to. Reading a
message does not delete it. Each reader keeps a bookmark.

| Term | Meaning | In this project |
|---|---|---|
| **Broker** | A Kafka server | One broker |
| **Topic** | A named log | `orders`, `orders.dlq` |
| **Partition** | One lane of a topic. Order is kept inside a lane, not across lanes | 6 per topic (2 in `cloud`) |
| **Key** | Decides which lane a message goes to. Same key, same lane | the order ID |
| **Producer** | Sends messages | `producer-api` |
| **Consumer** | Reads messages | `stream-consumer` |
| **Consumer group** | Consumers that share a topic's lanes | `pulsestream-consumer`, `pulsestream-dlq` |
| **Offset** | Position of a message in a lane, used as the bookmark | saved per group |
| **Lag** | Newest offset minus the bookmark | messages waiting |
| **Rebalance** | Lanes are redistributed when a consumer joins or leaves | happens when scaling |
| **Replication** | Copies of data on other brokers | 1 copy only here, fine for a demo |

One rule to remember: **inside a group, one lane is read by only one consumer at a time.** With 6 lanes,
a seventh consumer thread would sit idle.

### How Spring Boot connects

**Step 1: the library.** `backend/common/pom.xml` includes `spring-kafka`. Spring Boot sees it and builds
the Kafka clients for you from the settings.

**Step 2: the settings.** In `backend/common/src/main/resources/pulsestream-defaults.yml`:

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092        # where to find Kafka first
    producer:
      key-serializer: ...StringSerializer    # turn the key into bytes
      value-serializer: ...StringSerializer  # turn the message into bytes
      acks: all                              # "sent" only once Kafka has safely stored it
    consumer:
      group-id: pulsestream-consumer         # which team this reader belongs to
      auto-offset-reset: earliest            # a new group starts from the oldest message
      max-poll-records: 50                   # fetch at most 50 messages at a time
    listener:
      ack-mode: record                       # move the bookmark after each message is handled
      observation-enabled: true              # record a trace span for each message
    template:
      observation-enabled: true              # the same for sending
```

Each service imports this file from its own `application.yml`.

**Step 3: the address.** There are two, because "localhost" means something different inside a container.

| Who is connecting | Address | Set by |
|---|---|---|
| A program on your laptop | `localhost:9092` | the default above |
| A container in Docker Compose | `kafka:19092` | `SPRING_KAFKA_BOOTSTRAP_SERVERS` in `infra/docker-compose.yml` |

In the Compose file, `KAFKA_LISTENERS` opens both doors and `KAFKA_ADVERTISED_LISTENERS` tells clients
which address to use after the first contact. A wrong advertised address is the most common reason a Kafka
client "connects and then times out".

**Step 4: the topics.** Automatic topic creation is switched off. The `kafka-init` container creates
`orders` and `orders.dlq` with 6 partitions, and `KafkaTopicsConfig.java` creates them if they are missing.
The number comes from `pulsestream.partitions` (variable `PULSESTREAM_PARTITIONS`): 6 by default and 2 in the
`cloud` profile, because Aiven's free tier allows only 2. If something else creates the topics, as Compose
does here, the two numbers must match.

**Step 5: sending.** `KafkaEventPublisher.java`:

```java
public CompletableFuture<Void> publish(String key, String payload) {
    return kafka.send(Topics.ORDERS, key, payload).thenApply(result -> null);
}
```

`kafka` is a `KafkaTemplate`, Spring's ready-made sender. `send` returns at once with a
`CompletableFuture`, a promise that completes when Kafka confirms. `OrderService` waits up to 5 seconds for
it. If it fails, the client gets `503` and the idempotency key is released so a retry works.

**Step 6: receiving.** `KafkaOrderListener.java`:

```java
@KafkaListener(id = "orders", idIsGroup = false, topics = Topics.ORDERS,
        concurrency = "#{T(java.lang.Math).min(3, ${pulsestream.partitions})}")
void onOrder(ConsumerRecord<String, String> record) {
    handler.handle(record.value(), record.partition());
}
```

You never write a loop. Spring asks Kafka for messages and calls this method once for each one.

**Step 7: the bookmark.** The offset moves only after the method finishes. If the program dies halfway,
the message is delivered again. This is **at-least-once** delivery: nothing is lost, but repeats can
happen. That is why the consumer checks for duplicates.

**Step 8: retries and the dead-letter topic.** `KafkaConsumerConfig.java` configures a
`DefaultErrorHandler`:

- the method throws an error;
- the same message is retried after 0.5 s, 1 s and 2 s (4 attempts in total);
- then it is published to `orders.dlq` with headers giving the reason, error and attempt count;
- `InvalidOrderException` (unreadable message) is not retried;
- `KafkaDeadLetterListener.java` reads `orders.dlq` and saves each entry to the `dead_letters` table.

---

## 6. Multithreading: cooks and stoves

A **thread** is one worker inside a program that does one thing at a time. A **kitchen** is a program,
a **stove** with its cook is a thread, and more stoves let one kitchen cook several dishes at once.

### Where threads are used

| Threads | How many | Restaurant picture | Where it is set |
|---|---|---|---|
| Web request threads | Up to 200 (Tomcat's default) | Waiters | Spring Boot default |
| Order listener threads | **3 per consumer program** (2 in `cloud`) | Stoves in a kitchen | `concurrency`: 3, or the partition count if smaller |
| Dead-letter listener | 1 per consumer program | The person handling the problem tray | `@KafkaListener` default |
| Kafka producer's sender | 1 per program | Runner carrying tickets to the rail | inside the Kafka library |
| Scheduled jobs | Pool of 4 | Staff doing timed chores | `spring.task.scheduling.pool.size` |
| Database connections | Pool of 8 (not threads, but a limit) | Pens for the account book | `hikari.maximum-pool-size` |
| In-memory broker (`standalone` profile only) | 6, one per partition | Six stoves | `InMemoryBroker.java` |

These are ordinary **platform threads**. Java 21 **virtual threads are not switched on**.

### Stoves and rail sections

```
Docker Compose: 1 kitchen, 3 stoves          Kubernetes (Helm): 2 kitchens, 3 stoves each

  stove 1  -> sections 0, 1                    kitchen A -> sections 0, 1, 2  (one per stove)
  stove 2  -> sections 2, 3                    kitchen B -> sections 3, 4, 5  (one per stove)
  stove 3  -> sections 4, 5
```

Kafka chooses the exact assignment. What matters is that each section has exactly one stove.
In the `cloud` profile there are only 2 sections, so one kitchen uses 2 stoves.

- Six sections allow at most six busy stoves. Autoscaling is therefore capped at 6 consumer programs, and
  beyond 2 programs some stoves already sit idle.
- One section is handled by one stove, so tickets in a section stay **in order**.
- The downside: while a stove retries a bad ticket (0.5 + 1 + 2 seconds of waiting), or waits on a slow
  supplier, **every ticket behind it in that section waits**. This is called head-of-line blocking.

### Jobs that run on a timer (`@Scheduled`)

| Job | Every | Does |
|---|---|---|
| `TelemetryStreamer.publish` | 1 s | Sends a snapshot to each open dashboard |
| `ConsumerHeartbeat.beat` | 1 s | Says "this consumer is alive" with its breaker state and partitions |
| `TelemetrySpanProcessor.flush` | 0.5 s | Writes buffered trace spans |
| `RetentionJob.purge` | 60 s | Deletes orders older than 1 hour, keeps the newest 500 dead letters |

### Sharing data safely between threads

Two cooks writing on the same sticky note at once would ruin it. The project uses:

| Tool | What it does | Where |
|---|---|---|
| `LongAdder` | A counter many threads can add to | `OrderProcessor`, `InMemoryTelemetryStore` |
| `volatile` | A change made by one thread is seen by the others | `TelemetryStreamer`, `InMemoryLatencySwitch` |
| `ConcurrentHashMap` | A map safe for many threads | in-memory stores, SSE subscriber set |
| `synchronized` | Only one thread inside at a time | latency and span lists in `InMemoryTelemetryStore` |
| `AtomicInteger`, `BlockingQueue` | Safe counter and waiting line | `InMemoryBroker` |
| Redis **Lua script** | Several steps run as one, even across programs | `RedisRateLimiter` |

In the burst scenario, `ScenarioService` starts all the sends without waiting, collects their
`CompletableFuture`s, and then waits once for all of them (`allOf`). Sending 500 one at a time, each
waiting for a reply, would be much slower.

---

## 7. The backend, class by class

Four Maven **modules** (sub-projects) under `backend/`. Java files live in
`<module>/src/main/java/io/pulsestream/...`.

### Ports and adapters

A **port** is an interface: a description of what is needed. An **adapter** is one way of doing it.
Business code uses ports only, so the adapter can be swapped by profile.

| Port (`common/.../port/`) | Meaning | Real adapter | Standalone adapter |
|---|---|---|---|
| `EventPublisher` | send an order | `KafkaEventPublisher` | `InMemoryBroker` |
| `BacklogProbe` | how many are waiting | `KafkaBacklogProbe` | `InMemoryBroker` |
| `AssignmentSource` | which partitions are mine | `KafkaOrderListener` | `InMemoryBroker` |
| `OrderHandler` | process one order | `OrderProcessor` | `OrderProcessor` |
| `DeadLetterHandler` | store a failed message | `DeadLetterRecorder` | `DeadLetterRecorder` |
| `IdempotencyStore` | remember keys | `RedisIdempotencyStore` | `InMemoryIdempotencyStore` |
| `RateLimiter` | allow or refuse | `RedisRateLimiter` | `InMemoryRateLimiter` |
| `LatencySwitch` | slow payments on demand | `RedisLatencySwitch` | `InMemoryLatencySwitch` |
| `TelemetryStore` | live counters | `RedisTelemetryStore` | `InMemoryTelemetryStore` |

`@Profile("!standalone")` means "use when not standalone", so the real adapters serve both the `docker` and
`cloud` profiles. `@Profile("standalone")` is the opposite.

### `common`: shared by both services

| Class | Job |
|---|---|
| `OrderEvent` | The order message: ID, customer, amount, currency, time, poison flag |
| `OrderCodec` | Converts an order to JSON text and back, rejects unreadable ones |
| `Topics` | The two topic names |
| `RetryPolicy` | How many retries and how long between them |
| `DeadLetter`, `InvalidOrderException` | A failed message, and "retrying is pointless" |
| `db/OrderRepository`, `db/DeadLetterRepository` | SQL for the two tables |
| `kafka/KafkaTopicsConfig` | Declares the topics |
| `redis/*`, `memory/*` | The adapters in the table above |
| `telemetry/Telemetry` | Counts each outcome for Prometheus and for the dashboard |
| `telemetry/TelemetrySnapshot` | The shape of the live data sent to the dashboard |
| `telemetry/Counter`, `ConsumerStatus`, `SpanRecord` | Parts of that data |
| `tracing/*` | Keeps recent spans, and keeps health checks out of traces |
| `config/CommonConfig` | The clock, the retry policy, and switches scheduling on |

### `producer-api` (port 8080): the front door

| Class | Job |
|---|---|
| `web/OrderController` | `POST /api/orders` with input validation |
| `web/ScenarioController` | The burst, poison and latency buttons |
| `web/DlqController` | `GET /api/dlq` |
| `web/TelemetryController` | `GET /api/stream/telemetry` |
| `web/CorsConfig` | Which websites may call this API from a browser |
| `web/ApiExceptionHandler` | Turns errors into tidy responses (`429`, `503`) |
| `service/OrderService` | Idempotency check, then publish |
| `service/ScenarioService` | Generates test load and failures |
| `service/ClientLimits` | Rate limits per client address |
| `kafka/*` | Sends to Kafka and reads lag |
| `telemetry/TelemetrySnapshots` | Builds one snapshot (rates, p50 and p95, lag) |
| `telemetry/TelemetryStreamer` | Pushes it to up to 100 open dashboards |

### `stream-consumer` (port 8081): the worker

| Class | Job |
|---|---|
| `OrderProcessor` | The core: decode, skip repeats, pay, save, count |
| `PaymentGateway` | A pretend payment service that just sleeps (5 ms normally) |
| `BreakerConfig` | Circuit breaker settings |
| `DeadLetterRecorder` | Saves dead letters |
| `ConsumerHeartbeat` | Reports that it is alive |
| `RetentionJob` | Cleans old data |
| `PoisonOrderException` | The deliberate failure |
| `kafka/*` | Listeners, retries, dead-letter publishing |

The heart of the system, shortened from `OrderProcessor.java`:

```java
OrderEvent order = codec.decode(payload);
if (idempotency.exists("processed:" + order.orderId())) { /* repeat: skip */ return; }
if (order.poison()) throw new PoisonOrderException(order.orderId());

String status = "COMPLETED";
try {
    breaker.executeRunnable(payments::charge);
} catch (CallNotPermittedException e) {
    status = "DEFERRED";                       // breaker is open
}
boolean inserted = orders.insert(order, status, partition, now);
idempotency.claim("processed:" + order.orderId(), status, PROCESSED_TTL);
```

### `standalone-app`

`StandaloneApplication` loads the beans of all the other modules into one program.
Two settings files choose what it connects to:

- `application-standalone.yml` switches off Kafka and Redis and points the database at H2.
- `application-cloud.yml` reads the addresses and logins of the managed services from environment variables.
- `CloudKafkaCertificates` (only in `cloud`) passes the certificate variables to Kafka, and leaves out any
  that are empty, because the Kafka client rejects an empty certificate.

---

## 8. Redis, PostgreSQL and the API

### Redis: fast, temporary memory

Redis keeps data in RAM as key and value. It is very fast. Here it saves nothing to disk, so a restart
empties it.

| Key | Holds | Expires |
|---|---|---|
| `ps:idem:api:<key>` | Order ID for an `Idempotency-Key` | 10 min |
| `ps:idem:processed:<orderId>` | Mark that an order was processed | 10 min |
| `ps:rate:orders:<client>`, `ps:rate:scenarios:<client>` | Recent request times | 10 s window |
| `ps:latency-injection` | Current artificial delay | the chosen duration |
| `ps:counters`, `ps:partitions` | Totals for the dashboard | never |
| `ps:latencies`, `ps:spans` | Last 200 timings, last 100 spans | trimmed by size |
| `ps:consumers`, `ps:consumer:<id>` | Which consumers are alive | 5 s without a heartbeat |

The rate limiter is a **sliding window**: it counts your requests in the last 10 seconds, wherever "now"
is. Limits: 25 orders and 10 scenario calls per client.

### PostgreSQL: the permanent record

A relational database: tables with rows and columns, queried with SQL.

| Table | Columns that matter |
|---|---|
| `orders` | `order_id` (primary key), `amount`, `status`, `partition_no`, `created_at`, `processed_at` |
| `dead_letters` | `id`, `order_id`, `reason`, `error`, `attempts`, `payload`, `failed_at` |

**Flyway** creates the tables from `common/src/main/resources/db/migration/V1__orders_and_dead_letters.sql`
when a service starts. To change the schema, add a `V2__...sql` file; do not edit `V1`.

Duplicates are blocked twice: the Redis mark (quick check) and the primary key (the real guarantee).

### API

| Request | Body | Effect |
|---|---|---|
| `POST /api/orders` | `customerId`, `amount`, `currency`; optional header `Idempotency-Key` | `202`, `200` for a repeated key, `429` over the limit |
| `POST /api/scenarios/burst` | `count` 1 to 500, default 500 | Load, 5% sent twice |
| `POST /api/scenarios/poison` | `type` `failing` or `malformed`, `count` 1 to 10 | Failures |
| `POST /api/scenarios/latency` | `delayMs` 0 to 5000, `durationSeconds` 0 to 120 (0 stops) | Slow payments |
| `GET /api/dlq?limit=50` | | Newest dead letters |
| `GET /api/stream/telemetry` | | One snapshot per second |
| `GET /actuator/health` | | Is the service healthy? |
| `GET /actuator/prometheus` | | Metrics (ports 8080 and 8081) |

Try it from PowerShell while the backend runs:

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/orders -ContentType 'application/json' -Body '{"customerId":"me","amount":19.99,"currency":"USD"}'
```

---

## 9. Failure scenarios

| Scenario | What happens | What to watch |
|---|---|---|
| **Burst** (500 orders) | Kafka holds the backlog; 25 extra copies are skipped | Lag rises then falls; "Duplicates" grows |
| **Failing poison** | 4 attempts, then dead letter | "Retried" +3, "Dead-lettered" +1 |
| **Malformed poison** | Dead letter at once | DLQ table shows "unreadable" |
| **Latency** | Payments slow, breaker opens | Breaker badge turns open; "Deferred" grows |
| **Rate limiter test** (40 orders) | About 25 accepted, 15 refused | "Rate limited" grows |

### The circuit breaker

Like an electrical fuse, it stops calls to a sick service.

```
CLOSED (normal) ──half of recent calls slow or failed──► OPEN (no calls)
     ▲                                                      │ after 5 s
     └──────── trial calls fine ──── HALF_OPEN (3 trials) ◄─┘
                                        │
                                        └── still slow ──► OPEN
```

Settings: looks at the last 10 calls, needs at least 5, opens at 50%, "slow" means over 1 second.

**Important:** the breaker only reacts when orders are flowing. After you inject latency, send orders
(press the burst button), or nothing changes. Choose a delay over 1000 ms.

In a test run (2000 ms delay, then a 500-order burst), the breaker opened after a handful of slow payments
and 494 of the 500 orders were saved as `DEFERRED`. Afterwards it showed **half-open** and stayed that way
until more orders arrived to act as trial calls. Send another burst once the delay has ended to close it.

---

## 10. Monitoring

Three kinds of information:

| Kind | Answers | Tool here |
|---|---|---|
| **Metrics** | How many, how fast, how full, over time | Prometheus and Grafana |
| **Traces** | What path did one request take, and where was it slow | Jaeger |
| **Logs** | What did the program say | `docker compose logs` |

### Prometheus (http://localhost:9090)

1. Each service publishes a text page of numbers at `/actuator/prometheus`. A library called
   **Micrometer** produces it.
2. Every 5 seconds Prometheus **scrapes** (downloads) that page. It pulls; services do not push.
3. It stores each value with a timestamp.

Settings are in `infra/prometheus/prometheus.yml`. Under **Status > Target health** you see which services
answer. `standalone-app` shows as down in the full stack, because it is not running. That is expected.

A **counter** only goes up, so you usually ask for its rate. Queries are written in **PromQL**:

| Question | Query |
|---|---|
| Is each service up? | `up{job="pulsestream"}` |
| Orders per second by outcome | `sum by (outcome) (rate(pulsestream_orders_total[1m]))` |
| HTTP requests per second | `sum by (application) (rate(http_server_requests_seconds_count[1m]))` |
| Java memory used | `sum by (application) (jvm_memory_used_bytes{area="heap"})` |
| Consumer lag | `max by (application) (kafka_consumer_fetch_manager_records_lag_max)` |

Read the second as: take the order counters, work out how fast each grew over the last minute, and add them
up separately for each outcome.

### Grafana (http://localhost:3001)

Grafana stores no measurements. It sends queries to Prometheus and draws the answers. The user name and
password are set in `infra/docker-compose.yml`. Open **Dashboards > PulseStream > PulseStream Overview**.

| Panel | What it tells you | Worry when |
|---|---|---|
| Service up | 1 means reachable | 0 |
| HTTP requests per second | API traffic (only `producer-api` shows; the consumer receives no web requests) | unexpected spikes |
| JVM heap used | Java memory | climbs and never drops |
| Process CPU usage | 1.0 means all of the CPU | stays high |
| Orders per second by outcome | accepted, processed, retried and so on | dead-lettered rises |
| Payment circuit breaker state | closed, open, half open | open |
| Consumer lag (max records) | orders waiting | keeps growing |
| Payment calls per second | successful, slow, refused | many refused |

The dashboard and data source are loaded automatically from `infra/grafana/`.

### Jaeger (http://localhost:16686)

A **span** is one timed step. A **trace** is all the spans of one request: `POST /api/orders`, then
"orders send", then "orders receive". The trace ID travels **inside the Kafka message headers**, so the two
services appear on one timeline. Pick a service, press **Find Traces**, and open one.

### The project's own dashboard is separate

Your dashboard at port 3000 does **not** read Prometheus. `producer-api` pushes it a snapshot each second
using **SSE** (Server-Sent Events: one HTTP connection that the server keeps writing to). The numbers come
from counters in Redis.

---

## 11. The frontend

A **Next.js** (React) app in `frontend/`, written in TypeScript and styled with Tailwind.

| File | Job |
|---|---|
| `src/app/page.tsx`, `layout.tsx` | The single page |
| `src/components/Dashboard.tsx` | Puts everything together |
| `components/MetricCards.tsx` | The eight number cards |
| `components/Topology.tsx` + `lib/topology.ts` | The pipeline diagram |
| `components/ThroughputChart.tsx` | Orders per second, last minute |
| `components/ControlPanel.tsx` | The chaos and load buttons |
| `components/DlqTable.tsx` | Dead letters with their contents |
| `components/TracePanel.tsx` + `lib/traces.ts` | Recent traces |
| `components/StatusBadge.tsx`, `Panel.tsx` | Live or Simulated label; card frame |
| `lib/dashboardStore.ts` | Holds the current data and switches sources |
| `lib/sources/live.ts` | Talks to the real backend |
| `lib/sources/simulated.ts` | Fake backend that runs in the browser |
| `lib/telemetry.ts` | The data shape, matching the Java `TelemetrySnapshot` |

If no snapshot arrives for 4 seconds, the dashboard switches to **Simulated** data and keeps trying to
reconnect. **Always check the badge.** Simulated numbers do not come from your backend.

The backend address comes from `NEXT_PUBLIC_API_URL` (default `http://localhost:8080`).

---

## 12. Infrastructure

To run it on your laptop you need only **Docker** and **Node**. Kubernetes, Helm, Render and Vercel are
ways to host it elsewhere.

### Containers

- An **image** is a packaged program with everything it needs, like a sealed lunch box.
- A **container** is a running copy of an image, isolated from the rest of your computer.
- A **Dockerfile** is the recipe for an image.

`backend/Dockerfile` has two stages:

1. **Build** (image with Maven and a JDK): compiles the module named by `MODULE` into a jar.
2. **Run** (small image with only a Java runtime): copies the jar in and runs it as a non-administrator user,
   letting Java use 60% of the container's memory for its heap.

The result is small, and one Dockerfile serves all three programs.

### Docker Compose (`infra/docker-compose.yml`)

Starts several containers together and connects them on a private network where they find each other by
name (`kafka`, `redis`, `postgres`).

| Service | What it is | Profile |
|---|---|---|
| `kafka` | The broker | always |
| `kafka-init` | Creates the topics, then exits | always |
| `redis` | Temporary memory | always |
| `postgres` | Database, kept in a **volume** so data survives restarts | always |
| `jaeger` | Traces | always |
| `prometheus` | Metrics | always |
| `grafana` | Charts | always |
| `producer-api`, `stream-consumer` | Your two services | `apps` |
| `standalone-app` | The all-in-one version | `standalone` |
| `standalone-cloud` | The all-in-one version against the managed services, limited to 512 MB as on Render. Reads `.env` | `cloud` |

- **Profile** (Compose): optional services, started only when you ask. It is not the same as a Spring profile.
- **Healthcheck:** how Docker knows a service is ready.
- **`depends_on`:** do not start the app before Kafka, Redis and the database are ready.
- **`127.0.0.1:8080:8080`:** reachable from your computer only.

### Kubernetes

Kubernetes runs containers across machines, restarts failed ones and adds copies under load.

| Object | Meaning | Here |
|---|---|---|
| **Pod** | One running instance (usually one container) | one consumer |
| **Deployment** | "Keep N identical pods running" | producer-api, stream-consumer, redis |
| **StatefulSet** | Like a Deployment, for things with their own disk | kafka, postgres |
| **Job** | Run once until it succeeds | topic creation |
| **Service** | A stable name and address for pods | `...-kafka` |
| **ConfigMap** | Non-secret settings | Kafka and database addresses |
| **Secret** | Sensitive settings | database login |
| **HorizontalPodAutoscaler** | Adds or removes pods by CPU use | consumers: 2 to 6 at 70% |
| **Probes** | Startup, liveness (restart it?) and readiness (send it traffic?) checks | actuator health pages |

### Helm

Helm is a template system for Kubernetes files. `infra/helm/pulsestream/` has templates with blanks, and
`values.yaml` fills them. `infra/render-k8s.sh` writes the finished files to `infra/k8s/`.

**Edit the chart, then render. Never edit `infra/k8s` by hand.** CI fails if they differ.

The chart does not include Prometheus, Grafana or Jaeger.

### CI (`.github/workflows/ci.yml`)

On each push to `main` and each pull request, GitHub runs:

| Job | Checks |
|---|---|
| Backend tests | `mvnw verify`, including tests against real Kafka and PostgreSQL containers (Testcontainers) |
| Images | Builds all three images and checks they start |
| Frontend | lint, tests, build |
| Manifests | Compose file, `helm lint`, `infra/k8s` up to date, Kubernetes schemas |

### Hosting

- **Render** (`render.yaml`): runs `standalone-app` with the `cloud` profile in one free container. Orders are
  kept in Neon, so a restart does not lose them (they are still deleted after 1 hour). A sleeping service
  takes about a minute to wake.
- **Vercel:** hosts the frontend. Set the root directory to `frontend` and `NEXT_PUBLIC_API_URL` to the
  backend's address.

Step-by-step deployment is in `README.md`.

### Managed services (free tier)

A **managed service** is a server that someone else runs for you. You get an address and a login. Render's
free tier has room for one program only, so Kafka, Redis and PostgreSQL are rented separately:

| On your laptop (Compose) | In `cloud` | Variables |
|---|---|---|
| `kafka` container | **Aiven** for Apache Kafka | `KAFKA_BOOTSTRAP_SERVERS` and the login variables below |
| `redis` container | **Upstash** Redis | `REDIS_URL` |
| `postgres` container | **Neon** PostgreSQL | `SPRING_DATASOURCE_URL`, `_USERNAME`, `_PASSWORD` |

Because these are reached over the internet, every connection is encrypted with **TLS**. Kafka also needs to
know who you are, in one of two ways (`KAFKA_SECURITY_PROTOCOL`):

| Value | How you prove who you are | Variables |
|---|---|---|
| `SASL_SSL` (default) | User name and password | `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `KAFKA_SASL_MECHANISM` |
| `SSL` | A client certificate and its private key (mutual TLS) | `KAFKA_CLIENT_CERT`, `KAFKA_CLIENT_KEY` |

Both also use `KAFKA_CA_CERT`, the certificate that lets the app check it is really talking to Aiven.
Certificates are pasted in as **PEM** text, the `-----BEGIN ...-----` blocks.

The format of every value is in `.env.example`. Real values go in `.env` (ignored by git) or in Render's
settings, never in a committed file. The `cloud` profile is covered by configuration tests, but has **not yet
been run against the real Aiven, Upstash and Neon services**.

---

## 13. How to run it

All commands are for PowerShell, from the project root.

### Before you start

- Open **Docker Desktop** and wait until it says it is running.
- Node 22.22+, 24.15+ or 26.
- Java 21, only for running backend tests.

### Full stack (best for learning)

```powershell
docker compose -f infra/docker-compose.yml --profile apps up -d --build
```

```powershell
docker compose -f infra/docker-compose.yml --profile apps ps
```

Wait until the services say `healthy`. The first run downloads images and takes a while.

Then the dashboard, in its own terminal window:

```powershell
cd frontend
```

```powershell
npm ci
```

```powershell
npm run dev
```

`npm run dev` also writes a file called `frontend/AGENTS.md`. Next.js generates it for coding assistants.
It is not part of the project, and you can delete it or commit it.

| Open | Address |
|---|---|
| Dashboard | http://localhost:3000 |
| Grafana | http://localhost:3001 |
| Prometheus | http://localhost:9090 |
| Jaeger | http://localhost:16686 |

### A 10-minute tour

1. Check the dashboard badge says **Live**.
2. Press **Send 500-event burst**. Watch the cards, the diagram and the Grafana order panel.
3. Inject a **failing** poison pill. Watch "Retried" reach 3, then look at the dead-letter table.
4. Inject a **malformed** one and compare.
5. Set latency to 2000 ms, inject it, then send a burst. Watch the breaker open.
6. Press **Test rate limiter** with 40.
7. Open Jaeger and follow one trace from the API to the consumer.

### Look inside

Follow the consumer's log:

```powershell
docker compose -f infra/docker-compose.yml logs -f stream-consumer
```

See Kafka's lag yourself:

```powershell
docker compose -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --describe --group pulsestream-consumer
```

Count orders in the database:

```powershell
docker compose -f infra/docker-compose.yml exec postgres psql -U pulsestream -d pulsestream -c "select status, count(*) from orders group by status"
```

List Redis keys:

```powershell
docker compose -f infra/docker-compose.yml exec redis redis-cli --scan --pattern "ps:*"
```

### Stop

Press `Ctrl+C` in the dashboard window, then:

```powershell
docker compose -f infra/docker-compose.yml --profile apps down
```

The database is kept. Adding `-v` also deletes it.

### Standalone (one program, no Kafka or Redis)

Stop the full stack first, because both use port 8080.

```powershell
docker compose -f infra/docker-compose.yml --profile standalone up -d --build standalone-app
```

```powershell
docker compose -f infra/docker-compose.yml --profile standalone down
```

Prometheus, Grafana and Jaeger are not started this way.

### Cloud profile (your Aiven, Upstash and Neon)

Create the three services (see `README.md`), copy the cloud block of `.env.example` into a file called `.env`
and fill it in. Stop the other stacks first, then:

```powershell
docker compose -f infra/docker-compose.yml --profile cloud up -d --build standalone-cloud
```

Open http://localhost:8080/actuator/health. `UP` means the database and Redis answer. It does not check Kafka,
so also press **Send 500-event burst** and watch the orders get processed.

```powershell
docker compose -f infra/docker-compose.yml --profile cloud down
```

### Frontend only

`npm run dev` with no backend shows simulated data.

### Tests

```powershell
cd backend; ./mvnw verify
```

```powershell
cd frontend; npm run lint; npm run test; npm run build
```

### If something goes wrong

| Symptom | Likely cause and fix |
|---|---|
| `failed to connect to the docker API` | Docker Desktop is not running |
| `port is already allocated` | Another program uses the port, or two of `apps`, `standalone` and `cloud` are up |
| Dashboard says **Simulated** | Backend not ready or not running; check `ps` and the logs |
| A service keeps restarting | Read its log with `docker compose ... logs <service>` |
| `429` when pressing buttons | You hit the rate limit; wait 10 seconds |
| Breaker never opens | No orders are flowing; send a burst after injecting latency |
| `cloud` app stops at startup | A required variable is missing or wrong; the log names it |
| `cloud` orders are refused or never processed | Aiven has powered the service off; turn it on in its console |
| Kafka log shows authentication or SSL errors | Check the port (SASL and SSL use different ones), the password and the CA certificate |

---

## 14. Known limits

Say these yourself before someone else finds them.

- Payment is simulated. It only sleeps.
- `DEFERRED` orders are saved, but nothing charges them later.
- Dead letters can be viewed but not replayed.
- One Kafka broker with one copy of the data: no protection against losing it.
- Redis is not saved to disk, so dashboard totals reset when it restarts.
- Orders older than 1 hour are deleted.
- The API has no login. It relies on rate limits.
- Both services share one database.

In the `cloud` profile there are also free-tier limits:

- **Aiven:** 2 partitions per topic, and an idle service is powered off until you turn it on again.
- **Upstash:** 500,000 commands a month. An awake app uses about 2 a second even when idle, and an open
  dashboard several more, so do not keep it awake with an uptime pinger.
- **Render:** 512 MB of memory for the whole app.
- No Prometheus, Grafana or Jaeger is deployed. The project's own dashboard is what you have.

---

## 15. Glossary

| Term | Short meaning |
|---|---|
| At-least-once | A message is never lost but may arrive twice |
| Backpressure / backlog | Work waiting because it arrives faster than it is done |
| Backoff | Waiting longer between each retry |
| CORS | Browser rule about which websites may call an API |
| Deduplication | Ignoring repeats |
| DLQ | Dead-letter queue: where failed messages go |
| Idempotent | Doing it twice has the same effect as once |
| Managed service | A server someone else runs for you |
| p50 / p95 | 50% / 95% of orders were at least this fast |
| PEM | A text format for certificates and keys |
| SASL | A way to log in with a user name and password |
| Scrape | Prometheus downloading a service's numbers |
| SSE | Server-Sent Events: live one-way updates over HTTP |
| Telemetry | Data a system reports about itself |
| Throughput | Amount of work per second |
| TLS | Encryption for network connections |
