## ADDED Requirements

### Requirement: Publish scans at least once
The system SHALL publish pending scans to Kafka, keyed by ticket id and including the event id. It SHALL mark a scan published only after Kafka acknowledges it.

#### Scenario: Successful publish
- **WHEN** the relay runs with a pending scan
- **THEN** the topic holds the scan with its event id, and the scan is marked published

#### Scenario: Relay crashes before marking
- **WHEN** Kafka acknowledges a scan but the relay stops before marking it
- **THEN** a later run publishes it again with the same event id, and the topic holds two copies

#### Scenario: Kafka outage
- **WHEN** the relay runs while Kafka is unavailable
- **THEN** scans stay pending and are published after Kafka recovers

### Requirement: No duplicates from client retries
The producer SHALL be configured so that a retry inside the Kafka client does not store a record twice.

#### Scenario: Acknowledgement is lost
- **WHEN** Kafka stores a record but its acknowledgement does not reach the producer, which retries
- **THEN** the topic holds the record once

#### Scenario: Protection switched off
- **WHEN** the same happens with `enable.idempotence` set to false
- **THEN** the topic holds the record twice
