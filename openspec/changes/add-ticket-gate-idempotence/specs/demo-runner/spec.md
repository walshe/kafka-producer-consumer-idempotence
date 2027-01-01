## ADDED Requirements

### Requirement: Local infrastructure
The project SHALL provide a single documented command that starts PostgreSQL and Kafka and waits until they are ready. They MUST be reachable only from the local machine and MUST NOT use the ports of the CQRS examples.

#### Scenario: Infrastructure is not running
- **WHEN** the demo is started without the infrastructure
- **THEN** it exits with a non-zero status and a message explaining how to start it

### Requirement: Scripted demo
The application SHALL run a console demo from a single documented command. For each step it SHALL show how many copies the topic holds, how many were delivered, and the resulting admissions and rejections:

- normal flow
- a lost acknowledgement, without and with `enable.idempotence`
- a relay crash before marking
- a consumer crash before committing the offset
- a copied ticket

#### Scenario: Successful run
- **WHEN** the documented command is run
- **THEN** each step has the described result and the exit status is 0

#### Scenario: Unexpected result
- **WHEN** a step does not have the expected result
- **THEN** the demo says so and the exit status is non-zero

#### Scenario: Repeated run
- **WHEN** the demo is run again without resetting the infrastructure
- **THEN** it completes successfully
