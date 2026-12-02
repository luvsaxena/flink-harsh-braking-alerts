# Flink harsh-braking alerts

A small Apache Flink job (Java) that watches a stream of vehicle events and raises an alert when one
vehicle brakes harshly **3 or more times within 10 minutes**.

It is a learning project to show stateful stream processing: keyed state, event-time windows,
watermarks, and idempotent alerts.

## What it does

```
Kafka topic          parse        keep only        assign event time     key by       de-duplicate     10-min tumbling     alert if
vehicle-events  ->  JSON    ->   HARSH_BRAKING ->  + watermarks      ->  vehicleId -> by eventId   -> event-time window -> count >= 3 -> Kafka topic
                                                                                                                                       vehicle-alerts
```

Input event (JSON):

```json
{"eventId":"e1","vehicleId":"V1","eventTimeMs":1700000000000,"type":"HARSH_BRAKING"}
```

Output alert (JSON, record key = `alertKey`):

```json
{"alertKey":"V1:1699999800000","vehicleId":"V1","windowStartMs":1699999800000,"windowEndMs":1700000400000,"count":3}
```

## Run the tests

The tests run the real pipeline on Flink's local runtime with in-memory input, so Kafka is not needed.

```bash
mvn test
```

Needs JDK 17 or newer and Maven. The first run downloads Flink and its dependencies.

## Run it against Kafka (optional)

```bash
docker compose up -d
# create the topics
docker exec -it $(docker ps -qf ancestor=apache/kafka:3.7.0) /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic vehicle-events
docker exec -it $(docker ps -qf ancestor=apache/kafka:3.7.0) /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic vehicle-alerts

# start the job (runs on Flink's local mini cluster)
mvn compile exec:exec

# in another terminal: send events, then read alerts
docker exec -it $(docker ps -qf ancestor=apache/kafka:3.7.0) /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic vehicle-events
docker exec -it $(docker ps -qf ancestor=apache/kafka:3.7.0) /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic vehicle-alerts --from-beginning --property print.key=true
```

A window only closes when the watermark passes its end, so send one event with a later `eventTimeMs`
(more than 10 minutes ahead) to make the earlier window fire.

## Design notes

**State.** `DeduplicateByEventId` keeps a `MapState<eventId, Boolean>` per vehicle. Flink scopes keyed
state to the current key automatically, so each vehicle has its own state. A TTL (60 minutes by default)
stops the state growing forever.

**Event time and watermarks.** Windows use the time stored in the event, not the arrival time. The
watermark is "highest event time seen minus 5 seconds", so events that arrive slightly out of order are
still counted. A window fires when the watermark passes its end. Events later than that are dropped
(a side output for late events would be a good next step).

**Idempotency, two layers.**
1. *Input:* a replayed or re-delivered event has the same `eventId`, so it is counted once.
2. *Output:* the alert key is `vehicleId:windowStart`, which is the same every time the same window is
   alerted. The Kafka sink is at-least-once, so after a failure an alert may be written twice, but with the
   same key, so a consumer can ignore the repeat.

**Flink or Kafka Streams?**

| | Flink | Kafka Streams |
|---|---|---|
| Runs as | Separate cluster (or local mini cluster) | A library inside your own Java service |
| Strengths | Rich event-time and watermark handling, complex event patterns, very large state, many sources and sinks | Simple to operate, no extra cluster, tight Kafka integration |
| Choose it when | Heavy event-time logic, large state, or multiple systems involved | Kafka-in, Kafka-out, simpler keyed aggregates |

For this job either would work. Kafka Streams would be less to run. Flink is used here to practise the
more general model.

## Limits and next steps

- The Kafka sink is at-least-once. For exactly-once, use `DeliveryGuarantee.EXACTLY_ONCE` with a
  transactional id prefix and read with `isolation.level=read_committed`.
- Late events are dropped silently. Add `allowedLateness` or a side output.
- State is held in memory by default. For large state, switch to the RocksDB state backend.
- Window contents are buffered until the window closes. An incremental `AggregateFunction` would use less memory.
- The job has not yet been run against a real Kafka by the author of this README; the tests are the
  first thing to run.
