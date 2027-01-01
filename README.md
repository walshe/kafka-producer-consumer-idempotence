# Idempotence in Kafka producers and consumers

"Kafka is idempotent if you switch it on" is a common misunderstanding. `enable.idempotence` covers one kind of
duplicate. Others come from crashes in the application, and some are not technical repeats at all. This example causes
each kind and shows what catches it.

The setting is a festival. Gates scan tickets and may be offline, so no gate knows whether a ticket was already used
elsewhere. A scan that is delivered twice must be ignored, but a copied ticket scanned at a second gate must be recorded
as rejected.

## Run it

Needs Docker, Java 21 and Maven.

```bash
docker compose up -d --wait      # PostgreSQL on port 35432, Kafka on 39092 and 39093
mvn -q compile exec:java         # the demo, which also uses port 39094; exit status 0 if all went as expected
mvn clean verify                 # the tests, in containers of their own
docker compose down -v           # remove everything
```

The demo can be run any number of times. Step 1 is the normal flow; steps 2 to 5 cause the four duplicates below, in order.

## The four duplicates

| # | What happens | Copies in the topic | Deliveries | Caught by |
|---|---|---|---|---|
| 1 | The Kafka client resends after a lost acknowledgement | 1 (2 without `enable.idempotence`) | the same | `enable.idempotence` in the producer |
| 2 | The relay crashes after sending, before marking the scan published | 2 | 2 | Event id, checked by the consumer |
| 3 | The consumer crashes after its database commit, before its offset commit | 1 | 2 | Event id, checked by the consumer |
| 4 | A copied ticket is scanned at another gate | 2 | 2 | Consumed ticket, checked by the consumer |

In 1 to 3 the same event is repeated and must be ignored. In 4 the event is new and must be recorded as a rejection.

The event id also catches duplicate 1 when `enable.idempotence` is off. The reverse is not true: the setting cannot catch
2, 3 or 4. So the check in the consumer is the one that cannot be left out.

## How it works

```mermaid
flowchart LR
    subgraph producer [Producer side]
        G[Gate] -->|save with a new event id| S[(gate.scans)]
        S -->|pending scans| R[ScanRelay]
        R -->|mark published| S
    end
    R -->|at least once| K[[Kafka topic]]
    K -->|at least once| C[ScanConsumer]
    subgraph consumer [Consumer side]
        C --> E[EntryStore]
        E -->|one transaction| T[(entry.processed_events<br/>entry.consumed_tickets<br/>entry.rejected_entries)]
    end
```

- **The gate** saves each scan with a random event id. The table is also the outbox: it keeps scans while Kafka is down,
  and it keeps the event id across a crash.
- **The relay** sends pending scans and marks each one after Kafka has acknowledged it.
- **The consumer** commits an offset only after the scan's transaction. If that fails, see
  [When processing fails](#when-processing-fails).

Both orders are deliberate. After a crash in between, the work is repeated. The opposite order would lose it.

Both sides use one PostgreSQL database here, to keep the setup small. They have separate schemas and never share a
transaction, so they would work the same with separate databases, as real gates would have.

### Two questions, one transaction

```mermaid
flowchart TD
    A[Scan delivered] --> B{Is the event id new?}
    B -->|no| C[REPEATED: change nothing]
    B -->|yes| D{Is the ticket unused?}
    D -->|yes| E[ADMITTED: record the ticket as consumed]
    D -->|no| F[REJECTED: record the rejection]
```

Each question is an `INSERT ... ON CONFLICT DO NOTHING` on a primary key, so this is also safe with several consumers.
The order matters: a repeated scan would otherwise find its own ticket used and be rejected.

### A lost acknowledgement

```mermaid
sequenceDiagram
    participant P as Producer
    participant X as Proxy
    participant K as Kafka
    P->>X: scan
    X->>K: scan
    K-->>X: acknowledged
    Note over X: drops the response and<br/>closes the connection
    P->>X: same scan, sent again by the client
    X->>K: same scan
    Note over K: enable.idempotence=true: recognized, not stored again<br/>enable.idempotence=false: stored a second time
    K-->>X: acknowledged
    X-->>P: acknowledged
```

This happens inside the Kafka client and needs a response that really gets lost, so the demo puts a small proxy between
the producer and Kafka. Clients connect to whatever address Kafka tells them, which is why Kafka has a second listener
that names the proxy's port.

### A crash in the relay or the consumer

```mermaid
sequenceDiagram
    participant R as Relay
    participant K as Kafka
    participant C as Consumer
    participant D as entry schema
    R->>K: scan
    K-->>R: acknowledged
    Note over R: crash before marking the scan
    R->>K: same event id, a new record for Kafka
    K->>C: first copy
    C->>D: ADMITTED
    Note over C: crash before committing the offset
    K->>C: first copy again
    C->>D: REPEATED
    C->>K: commit offset
    K->>C: second copy
    C->>D: REPEATED
    C->>K: commit offset
```

The diagram shows both crashes together; the demo causes them one at a time.

### When processing fails

```mermaid
flowchart TD
    A[Record delivered] --> B{Is it a valid scan?}
    B -->|no| D[Send to the dead-letter topic]
    B -->|yes| P[Process it, up to 3 attempts]
    P -->|an attempt succeeds| O[Commit the offset]
    P -->|all 3 fail| Q{What is the problem?}
    Q -->|the scan's data| D
    D --> O
    Q -->|anything else, such as an outage| S[Go back to the record with seek]
    S -->|next poll, a new round| A
```

The attempts are a loop inside the consumer, with pauses of 200 and 400 ms. They are safe to repeat because a failed
attempt is rolled back, and a successful one is recognized by its event id.

An outage is treated differently because the scan is fine. Otherwise every scan that arrives during an outage would end
up in the dead-letter topic. The consumer does not wait in the loop until the outage ends, because it has to keep calling
`poll()`: after `max.poll.interval.ms` (5 minutes by default) Kafka would give its partitions to another consumer.

To see the dead letters, with the error and the original position as headers (the demo does not cause any):

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic ticket-scans-dead-letter --from-beginning --timeout-ms 5000 \
  --formatter-property print.headers=true --formatter-property print.key=true
```

It stops 5 seconds after the last record, with a `TimeoutException` that can be ignored.

## Why not Kafka transactions?

Kafka's "exactly once" makes reading from Kafka, writing to Kafka and committing the offset one atomic step. Here the
result goes to PostgreSQL, which is not part of a Kafka transaction. A crash between the two commits would still
deliver the scan again, so the event id would be needed anyway. Nor would a transaction recognize a scan that the relay
sends again after a crash, because to Kafka that is a new record.

## Known limits

- **The first scan processed wins, not the earliest.** If a gate was offline, its scans arrive late, and the genuine
  visitor can be the one recorded as rejected. Changing that would need decisions that can be reversed.
- **Nobody is turned away.** Entry is decided after the scan, for the record.
- **Tickets are not checked against sales.** Any ticket id is accepted once.
- **`processed_events` grows forever.** Ids can be deleted once no repeat is possible. That depends on how long the topic
  keeps records and how long a gate may be offline.
- **Nothing reads the dead-letter topic.** Somebody has to look at it. A scan in there has also been overtaken: if its
  ticket was copied, the copy may have been admitted. It can hold a record twice, after a crash before the commit.
- **Run one relay per gate database.** Several would be safe, but would send more duplicates and could change the order
  of scans.
