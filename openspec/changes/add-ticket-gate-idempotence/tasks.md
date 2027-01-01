## 1. Project setup

- [x] 1.1 Create `pom.xml`, `docker-compose.yml` (ports 35432, 39092 and 39093, own project name), `Settings`, `Database` with both schemas, and topic creation
- [x] 1.2 Add the shared test containers and a smoke test; confirm `docker compose up -d --wait` succeeds

## 2. Lost acknowledgements

- [x] 2.1 Add the second Kafka listener and the TCP proxy that drops the response to one produce request
- [x] 2.2 Test that the topic holds two copies with `enable.idempotence=false` and one with `true`

## 3. Producer side

- [x] 3.1 Implement the gate, `ScanStore`, scan JSON and `ScanRelay`
- [x] 3.2 Test every `gate-scanning` and `scan-publishing` scenario, including a relay crash and a Kafka outage

## 4. Consumer side

- [x] 4.1 Implement `EntryStore` with both checks in one transaction
- [x] 4.2 Test repeats of admitted and rejected scans, copied tickets, both concurrent cases, and rollback
- [x] 4.3 Implement `ScanConsumer` with manual commits
- [x] 4.4 Test a crash before the offset commit, a database outage and a malformed record

## 5. Demo

- [x] 5.1 Implement `Demo` and `Main` with the five steps, a check after each, and the exit status
- [x] 5.2 Test a repeated run, an unexpected result and missing infrastructure

## 6. Documentation and verification

- [x] 6.1 Write `README.md` with run commands, the table of duplicates, Mermaid diagrams, why Kafka transactions are not used, and known limits; render the diagrams to check them
- [x] 6.2 Run `mvn clean verify`, then the demo twice in a row; confirm all tests pass and both runs exit with status 0

## 7. Limited retries

- [x] 7.1 Try a failing scan three times with a growing pause, then send it to a dead-letter topic, except during an outage
- [x] 7.2 Test a temporary failure, a scan that keeps failing, a malformed record and an outage
