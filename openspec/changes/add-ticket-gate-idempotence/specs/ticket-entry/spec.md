## ADDED Requirements

### Requirement: Process each event id once
The system SHALL ignore a scan whose event id has already been processed. Recording the event id and the entry decision MUST be atomic.

#### Scenario: Scan delivered twice
- **WHEN** the same scan is delivered twice
- **THEN** the ticket is admitted once and no rejection is recorded

#### Scenario: Rejected scan delivered twice
- **WHEN** a rejected scan is delivered again
- **THEN** only one rejection is recorded

#### Scenario: Copies processed concurrently
- **WHEN** several copies of one scan are processed at the same time
- **THEN** exactly one takes effect

#### Scenario: Decision cannot be stored
- **WHEN** the event id is recorded but storing the decision fails
- **THEN** neither is stored, and a later delivery processes the scan

### Requirement: Admit each ticket once
The system SHALL admit the first processed scan of a ticket and record the ticket as consumed. It SHALL record every other scan of that ticket as rejected.

#### Scenario: Copied ticket
- **WHEN** two scans with different event ids carry the same ticket
- **THEN** the first processed is admitted and the other is recorded as rejected with its gate

#### Scenario: Two copies concurrently
- **WHEN** two scans of one ticket are processed at the same time
- **THEN** one is admitted and the other is rejected

### Requirement: Commit offsets after processing
The consumer SHALL commit an offset only after the scan's transaction has committed.

#### Scenario: Consumer crashes before committing the offset
- **WHEN** the consumer processes a scan and stops before committing its offset
- **THEN** the scan is delivered again after a restart and has no further effect

#### Scenario: Database is unavailable
- **WHEN** scans arrive while the database is unavailable and it later recovers
- **THEN** every scan is processed once, and none is in the dead-letter topic

#### Scenario: Malformed record
- **WHEN** a record is not a valid scan
- **THEN** it is sent to the dead-letter topic without further attempts, and later scans are processed

### Requirement: Limited retries
The consumer SHALL try a failing scan at most three times in a row, with a growing pause in between. If the scan itself causes the error, the consumer SHALL then send it to a dead-letter topic with the reason, and commit its offset only after Kafka acknowledges that. If the database is the problem, the scan MUST NOT be sent there; the consumer SHALL stay at the scan and start again.

#### Scenario: Temporary failure
- **WHEN** processing a scan fails twice and then succeeds
- **THEN** the scan takes effect once, and the dead-letter topic does not hold it

#### Scenario: Scan keeps failing
- **WHEN** the database refuses a scan's data three times
- **THEN** the scan is in the dead-letter topic with the reason, and later scans are processed
