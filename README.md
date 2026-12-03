# kafka-delivery-guarantees

A small, runnable microservices system built to make Kafka's delivery guarantees concrete
instead of abstract. It is a real, working system: three
Spring Boot services, a Kafka broker, and Postgres, all in Docker.

The core trick: the **same stream of events is fanned out to three consumer groups**, each
wired with a different offset-commit strategy (at-most-once, naive at-least-once, and an
idempotent at-least-once). You send the same orders and watch three different stock totals
come out the other end - which is a much better way to internalize "at-least-once means your
consumer must be idempotent" than reading it in a blog post.

## Architecture

```
                 acks=all                    Kafka transaction               3 consumer groups,
                 idempotent producer         (read-process-write EOS)        same input stream
┌───────────────┐   orders.created   ┌──────────────────┐  orders.validated  ┌─────────────────────┐
│  order-service │ ─────────────────>│  order-processor  │───────────────────>│  inventory-service   │
│  (REST -> Kafka)│                  │ (Kafka -> Kafka)  │                    │  x3 @KafkaListener   │
└───────────────┘                    └──────────────────┘                    └──────────┬───────────┘
                                                                                          │
                                                                          non-retryable   │  Postgres:
                                                                          errors ─────────┤  inventory_stock
                                                                          orders.validated.DLT   processed_events
```

- **order-service** (`:8081`) - REST endpoint, publishes `OrderCreatedEvent` with an idempotent,
  `acks=all` producer.
- **order-processor** (`:8082`) - consumes `orders.created`, republishes `orders.validated`
  inside a single Kafka transaction (read-process-write exactly-once).
- **inventory-service** (`:8083`) - consumes `orders.validated` three times, once per group:
  `inventory-at-most-once`, `inventory-at-least-once`, `inventory-idempotent`. Each maintains
  its own stock total in Postgres so you can compare them directly.

## Kafka concepts, and where the code proves them

| Concept | Where | What to look at |
|---|---|---|
| Producer idempotence (`enable.idempotence=true`) | [order-service/application.yml](order-service/src/main/resources/application.yml) | Broker dedups the producer's own retried writes via PID + sequence number. Says nothing about consumers. |
| `acks=all` | same file | Leader waits for every in-sync replica before acking - the durability half of "delivery guarantee". |
| At-most-once consumer | [AtMostOnceListener.java](inventory-service/src/main/java/com/fstevanovic/deliveryguarantees/inventoryservice/listener/AtMostOnceListener.java) | `ack.acknowledge()` called **before** processing. A failure after that point is unrecoverable - Kafka has already forgotten the message. |
| At-least-once consumer (naive) | [AtLeastOnceListener.java](inventory-service/src/main/java/com/fstevanovic/deliveryguarantees/inventoryservice/listener/AtLeastOnceListener.java) | Business effect committed **before** `ack.acknowledge()`. A crash in that window causes redelivery, and this listener has no dedup - so it double-applies. |
| Idempotent consumer (effectively-once) | [IdempotentListener.java](inventory-service/src/main/java/com/fstevanovic/deliveryguarantees/inventoryservice/listener/IdempotentListener.java), [InventoryService.applyIdempotent](inventory-service/src/main/java/com/fstevanovic/deliveryguarantees/inventoryservice/service/InventoryService.java) | Same at-least-once delivery as above, but a `processed_events(event_id PRIMARY KEY)` insert and the business update share one DB transaction - a redelivery hits a unique-constraint violation and no-ops. **This is what "exactly-once" actually means in Kafka**: there is no delivery mode that gives it to you for free. |
| Kafka transactions / read-process-write EOS | [OrderValidationListener.java](order-processor/src/main/java/com/fstevanovic/deliveryguarantees/orderprocessor/listener/OrderValidationListener.java) | `spring.kafka.producer.transaction-id-prefix` wires a `KafkaTransactionManager` into the `@KafkaListener` container. The consumed offset commit and the produced record share one Kafka transaction: both happen or neither does. |
| `isolation.level=read_committed` | order-processor and inventory-service `application.yml` / `KafkaConsumerConfig` | Without it, a `read_uncommitted` consumer can see records from a transaction that later aborts. |
| Ordering guarantees | every producer call | All events key on `orderId`, so every event about one order lands on the same partition and is read in produce order. Ordering is **per-partition only** - there's no global order across partitions. |
| Non-retryable errors / dead-letter topic | [KafkaConsumerConfig.retryThenDeadLetter](inventory-service/src/main/java/com/fstevanovic/deliveryguarantees/inventoryservice/config/KafkaConsumerConfig.java) | `DefaultErrorHandler` retries transient failures 3x with backoff, but `IllegalArgumentException` (a "poison pill") skips straight to `orders.validated.DLT` via `DeadLetterPublishingRecoverer`. |
| Manual offset commit strategies | `KafkaConsumerConfig` (three `AckMode`s) | `MANUAL_IMMEDIATE` (commit synchronously per record) vs `MANUAL` (commit deferred to the container's normal cadence) - the difference between the at-most-once and at-least-once/idempotent factories. |

### A JPA gotcha worth knowing for the idempotency story

`ProcessedEvent` has a manually-assigned `UUID` primary key (not `@GeneratedValue`). Spring Data
JPA's default "is this new?" check is "is the ID null" - since ours never is, plain
`repository.save(...)` would silently call `EntityManager.merge()` (SELECT-then-UPDATE) instead
of `persist()` (INSERT), and a duplicate `eventId` would just update a timestamp instead of
throwing a constraint violation - quietly defeating the whole dedup mechanism. `ProcessedEvent`
implements `Persistable<UUID>` with `isNew()` hard-coded `true` to force every `save()` through
`persist()`. See the class Javadoc for the full explanation. This is a real bug I hit and fixed
while building this - worth knowing if you ever build an idempotent consumer on JPA yourself.

### A Spring Boot 4 gotcha this project ran into

Spring Boot 4 modularized autoconfiguration: `KafkaAutoConfiguration` and `FlywayAutoConfiguration`
no longer ship in the monolithic `spring-boot-autoconfigure` jar. Depending on plain
`spring-kafka` or `flyway-core` compiles fine but leaves you with **no auto-configured
`KafkaTemplate`/`ProducerFactory`/Flyway migrations at all** - a silent gap, not an error. Fixed
here by depending on `spring-boot-starter-kafka` and `spring-boot-starter-flyway`, and (a known
Boot 4 regression) explicitly adding `spring-boot-transaction` to order-processor so
`spring.kafka.producer.transaction-id-prefix` actually gets a `KafkaTransactionManager` wired up.
See the comments in each module's `pom.xml`.

## Running it

Everything here was built and verified against a live Docker stack (Java 25, Maven, Spring Boot
4.1.1, Kafka 4.3.1, Postgres 17) - not just written and hoped to work.

```bash
docker compose up --build
```

This starts:
- `kafka` (`localhost:9092`) - single-node KRaft broker, no ZooKeeper.
- `kafka-ui` (`localhost:8090`) - browse topics, partitions, consumer groups, and the DLT visually.
- `postgres` (`localhost:5432`, db/user/pass `inventory`/`inventory`/`inventory`).
- `order-service` (`:8081`), `order-processor` (`:8082`), `inventory-service` (`:8083`).

## Demo script

**1. Send a few normal orders** and watch `at-least-once` and `idempotent` diverge from each
other (both hit the same simulated once-per-event failure that forces a redelivery -
`inventory-service`'s `FailureSimulator`, toggle with `demo.failure-simulation`):

```bash
curl -X POST localhost:8081/api/orders -H 'Content-Type: application/json' \
  -d '{"sku":"widget","quantity":5,"amount":19.99}'
```

Send that 3 times, then:

```bash
curl localhost:8083/api/inventory/widget
# {"idempotent":-15,"at-least-once":-30,...}
```

`idempotent` decremented once per order (correct). `at-least-once` decremented **twice** per
order - the redelivery caused by the simulated failure re-ran a non-idempotent update.
`at-most-once` is very likely missing from the response entirely: the simulator fails
deterministically on every event's first attempt, and at-most-once already committed the offset
before that attempt, so every single message is lost with the simulator on. That's not a bug -
it's the sharpest possible illustration of "committing before processing has zero tolerance for
a fault in that window." Restart `inventory-service` with `-e DEMO_FAILURE_SIMULATION=false` to
see all three listeners agree instead.

**2. Send a poison pill** (structurally bad: non-positive quantity) and watch it go to the DLT
instead of retrying forever:

```bash
curl -X POST localhost:8081/api/orders/raw -H 'Content-Type: application/json' \
  -d '{"sku":"gadget","quantity":-2,"amount":9.99}'
```

Check `docker logs inventory-service` for `AT-MOST-ONCE ... dropping silently`, and inspect
`orders.validated.DLT` in kafka-ui (or `docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh
--bootstrap-server localhost:9092 --topic orders.validated.DLT --from-beginning`) to see the
`at-least-once` and `idempotent` listeners' rejected record, complete with the exception stack
trace in message headers.

**3. Send a business-invalid order** (non-positive amount - a different failure mode, handled a
layer up):

```bash
curl -X POST localhost:8081/api/orders/raw -H 'Content-Type: application/json' \
  -d '{"sku":"gadget","quantity":4,"amount":0}'
```

`order-processor` marks it `valid=false` and every inventory listener skips it cleanly - no
exception, no DLT, no stock effect. Compare this in the logs against step 2: two different kinds
of "bad event", handled at two different layers, which is realistic (the team owning
order-processor shouldn't need to know inventory-service's structural invariants).

**4. Watch it happen live** in kafka-ui at <http://localhost:8090>: topics, partition counts,
consumer group lag per group, and the dead-letter topic.

## Tests

```bash
./mvnw verify
```

Needs Docker: the integration tests start the same Postgres 17 and Kafka 4.3.1 images as
`docker-compose.yml` through Testcontainers. `verify` also runs a JaCoCo check and **fails the
build if line coverage of any module drops below 80%** (currently 94-100%; HTML reports in
`<module>/target/site/jacoco/`). CI runs the same command on every push.

What the tests prove, rather than describe:

| Test | Claim it backs up |
|---|---|
| `DeliveryGuaranteesTest` | One event, three listeners, three outcomes: idempotent applies it once, naive at-least-once twice, at-most-once never. A redelivered event is deduplicated quietly and never dead-lettered. |
| `NoFailureTest` | The control: with failure simulation off, all three agree. |
| `IdempotencyTest` | The dedup marker plus the stock update share one transaction; 8 threads delivering the same `eventId` apply it exactly once. |
| `DeadLetterTest` | A poison pill goes to `orders.validated.DLT` once per retrying listener, and a business-invalid order is skipped without effect. |
| `OrderValidationListenerTest` | The read-process-write hop against a real broker, read back with `read_committed`. |
| `OrderControllerTest`, `OrderProducerServiceTest` | Validation at the edge, the deliberately unvalidated `/raw` route, and keying by `orderId`. |

### A transaction gotcha the tests caught

The first version of `InventoryService.applyIdempotent` was `@Transactional` and caught the
`DataIntegrityViolationException` from the duplicate marker insert *inside* the method. It
looked right and the stock totals were right, but the failed `save` had already marked the
shared transaction rollback-only, so the commit at the end threw `UnexpectedRollbackException`:
a harmless duplicate became a listener error and was retried. The duplicate is now caught
*outside* the transaction (`TransactionTemplate`), which is the only place it can be handled.
`IdempotencyTest` fails on the old version.

## Interview talking points this maps to

- "What does Kafka actually guarantee?" -> nothing end-to-end for free; producer idempotence +
  `acks=all` guarantees the broker durably stores each producer-side write exactly once, but the
  consumer side is always at-least-once (with manual commit) or at-most-once (commit-before-process) -
  exactly-once is something *you* build with a dedup key and a transactional write.
- "How do you handle duplicate messages?" -> `IdempotentListener` + `ProcessedEvent`: an
  idempotency key, a unique constraint, one transaction covering both the marker and the effect.
- "What's exactly-once semantics (EOS) in Kafka, concretely?" -> `OrderValidationListener`:
  transactional producer + `KafkaTransactionManager` on the consumer container, read-process-write.
- "How do you stop a bad message from blocking a partition forever?" -> `DefaultErrorHandler`
  with `addNotRetryableExceptions` + `DeadLetterPublishingRecoverer`.
- "How do you guarantee ordering?" -> partition key choice (`orderId`), and the fact that it's
  only ever per-partition, never global.
- "Why would you choose more partitions?" -> parallelism across consumer instances in a group -
  each of the three groups here has 3 partitions available to spread across replicas of
  `inventory-service` if you scaled it out (remove the fixed `container_name` from
  `inventory-service` in docker-compose.yml first - compose refuses to scale a service whose
  container name is hard-coded - then `docker compose up --scale inventory-service=2` and watch
  partitions redistribute live in kafka-ui).
