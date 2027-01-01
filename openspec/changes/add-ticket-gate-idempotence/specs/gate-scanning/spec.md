## ADDED Requirements

### Requirement: Save each scan with its own event id
The system SHALL save each scan with a unique event id, the ticket id, the gate and the time, as pending publication. The event id MUST NOT change afterwards.

#### Scenario: Ticket is scanned
- **WHEN** a gate scans a ticket
- **THEN** one pending scan with its own event id is saved

#### Scenario: Same ticket scanned twice
- **WHEN** one ticket is scanned at two gates
- **THEN** two scans with different event ids are saved

### Requirement: Scan without Kafka
Scanning MUST NOT depend on Kafka or on the consumer being available.

#### Scenario: Kafka is unavailable
- **WHEN** a ticket is scanned while Kafka is unavailable
- **THEN** the scan is saved as pending
