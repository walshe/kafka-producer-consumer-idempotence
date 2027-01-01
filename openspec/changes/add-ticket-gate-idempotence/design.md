## Context

The two Kafka CQRS examples each use one form of consumer idempotence, as part of a larger story about drift between two stores. This project is only about duplicates, so it has no read/write split, queries or reconciler. See `proposal.md` for motivation and `specs/` for required behavior.

| # | Duplicate | Caught by |
|---|---|---|
| 1 | The Kafka client resends after a lost acknowledgement | `enable.idempotence` in the producer |
| 2 | The relay crashes after sending, before marking the scan published | Event id, checked by the consumer |
| 3 | The consumer crashes after its database commit, before its offset commit | Event id, checked by the consumer |
| 4 | A copied ticket is scanned at another gate | Consumed ticket, checked by the consumer |

In 1 to 3 the same event is repeated and must be ignored. In 4 the event is new and must be recorded as a rejection.

## Goals / Non-Goals

**Goals:**
- Show each duplicate happening, not only its absence.
- Make clear which layer catches what, and why no single layer is enough.
- Keep the code small enough to read in one sitting.

**Non-Goals:**
- Kafka transactions ("exactly once"). They cover Kafka to Kafka, not a PostgreSQL write. The README explains this.
- Turning visitors away in real time. Entry is decided after the scan, for the record.
- Checking that a ticket was ever sold.
- Replaying dead letters, and drift repair, which the CQRS examples show.

## Decisions

### 1. One database, two schemas

```
gate    scans             event_id PK, seq, ticket_id, gate, scanned_at, status
entry   processed_events  event_id PK
        consumed_tickets  ticket_id PK, event_id, gate
        rejected_entries  event_id PK, ticket_id, gate
```

The producer side uses only `gate` and the consumer side only `entry`. They share no transaction and communicate only through Kafka, so the example would work the same with separate databases, as real gates would have.

### 2. The scans table is the outbox
The event id is a random UUID, created when the ticket is scanned and saved with the scan. A relay publishes pending scans and marks them once Kafka acknowledges.

Here the scan itself is the event, so there is no second write to keep atomic, as there is in a typical outbox. The table is still needed: it keeps scans during an outage, and it keeps the event id across a crash. With an id created while sending, a repeat would look like a copied ticket.

### 3. Both checks in one transaction

```sql
INSERT INTO processed_events (event_id) VALUES (?) ON CONFLICT DO NOTHING;
-- no row inserted: a repeat, stop here

INSERT INTO consumed_tickets (ticket_id, event_id, gate) VALUES (...) ON CONFLICT (ticket_id) DO NOTHING;
-- no row inserted: the ticket is used, so insert into rejected_entries
```

The result is `REPEATED`, `ADMITTED` or `REJECTED`. The order matters: checking the ticket first would report a repeat as a copied ticket.

The primary keys make this safe with several consumers. If two transactions insert the same key, the second waits for the first.

*Alternative:* one table with a unique ticket id, without `processed_events`. A repeat could be recognized by comparing event ids in the other two tables. That is less storage, but hides the two separate questions this example is about.

### 4. The first scan processed wins
Scans are keyed by ticket id, so all scans of one ticket share a partition and are processed in the order they were published. That may differ from the order in which they were made, if a gate was offline. "Earliest scan wins" would need decisions that can be reversed, which is a different topic.

### 5. Causing a lost acknowledgement
Duplicate 1 happens inside the Kafka client and needs a real lost response. A small TCP proxy in the demo and tests sits between the producer and the broker. It forwards everything, but when armed it drops the response to the next produce request and closes the connection. The broker has stored the record, the client cannot know, and it sends again.

The same step runs twice: with `enable.idempotence=false` the topic holds two copies, with `true` one. Without this contrast the setting would appear to do nothing.

Clients follow the address the broker advertises, so Kafka gets a second listener that advertises the proxy's port. Only this step uses it.

*Alternative:* Toxiproxy. It works on bytes and timing, so it cannot pick out the response to one produce request.

### 6. Simulating crashes
Duplicates 2 and 3 use hooks that throw just before the scan is marked and just before the offset is committed. The relay or consumer is then discarded and a new one is started.

### 7. Consumer errors
Offsets are committed by hand after the transaction. A failing scan is tried up to three times in a local loop, with a pause that doubles. What happens then depends on the cause:

- **The scan itself** (SQLSTATE class 22 or 23): it goes to the dead-letter topic, and the offset is committed after the acknowledgement. Malformed records go there at once.
- **Anything else**, such as an outage: the consumer goes back to the record with `seek()` and starts again after the next poll. Otherwise an outage would move every arriving scan to the dead-letter topic.

Looping locally until an outage ends would exceed `max.poll.interval.ms`. A retry topic would change the order of a ticket's scans.

### 8. Infrastructure
`postgres:18.7` and `apache/kafka:4.4.0` under their own Compose project name. Ports: 35432 for PostgreSQL, 39092 for Kafka, 39093 for the second Kafka listener and 39094 for the proxy.

### 9. Demo
1. Normal flow: two tickets are admitted.
2. Lost acknowledgement, without and with `enable.idempotence`.
3. Relay crash: two copies in the topic, one entry.
4. Consumer crash: one copy in the topic, delivered twice, one entry.
5. Copied ticket: one admitted, one rejected.

In step 2 the copy sent without `enable.idempotence` is also caught by the event id, which shows that the consumer check is the one that cannot be left out.

Each run uses new ticket ids, so it can be repeated.

## Risks / Trade-offs

- **[The proxy depends on Kafka's wire format]** → It reads only the length and the API key at the start of each request, which are stable. It is built first, because step 2 depends on it.
- **[A late gate can make the genuine visitor the rejected one]** → Accepted and documented (Decision 4).
- **[`processed_events` grows forever]** → Documented. Ids can be deleted once no repeat is possible, which depends on topic retention and on how long a gate may be offline.
- **[A dead-lettered scan is overtaken by later scans of its ticket]** → Accepted and documented. The alternative is a blocked partition.
- **[An error wrongly taken for an outage blocks the partition]** → Accepted: it is visible in the log and loses nothing.
- **[One database could suggest a shared transaction]** → Separate schemas and classes, and a note in the README.
