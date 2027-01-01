## Why

"Kafka is idempotent if you switch it on" is a common misunderstanding. `enable.idempotence` covers one kind of duplicate; others come from crashes in the application, and some are not technical repeats at all. This project shows each kind, and what catches it, in one small example.

The example is festival entry. Gates scan tickets and may be offline, so no gate can know whether a ticket was already used elsewhere. A scan that is delivered twice must be ignored, but a copied ticket scanned at a second gate must be recorded as rejected.

## What Changes

- Add a standalone Java project with one PostgreSQL database and Kafka. It is not a CQRS example.
- Save each scan at the gate with a unique event id, and publish it from there at least once (outbox pattern).
- Consume scans so that each takes effect once: record the event id and the entry decision in one transaction.
- Record each ticket as consumed when it is first used, and reject later scans of the same ticket.
- Add a demo that causes four kinds of duplicate and shows what catches each.
- Add integration tests against real PostgreSQL and Kafka containers.

## Capabilities

### New Capabilities
- `gate-scanning`: Saving scans at the gate, each under its own event id, whether or not Kafka is available.
- `scan-publishing`: Publishing saved scans to Kafka at least once, without duplicates from the client's own retries.
- `ticket-entry`: Processing each scan once, and admitting each ticket once.
- `demo-runner`: Local infrastructure and a console demo of the four duplicates.

### Modified Capabilities

None.

## Impact

- **Code**: New Maven project in its own folder. It shares no code with the CQRS examples, and they are not changed.
- **Dependencies**: Java 21, Kafka client, PostgreSQL driver, HikariCP, Jackson; JUnit and Testcontainers for tests.
- **Systems**: Docker is required. The project uses its own ports, so it can run next to the CQRS examples.
- **APIs**: In-process Java API and console output only.
