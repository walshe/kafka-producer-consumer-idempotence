package example.tickets;

import static org.junit.jupiter.api.Assertions.assertTrue;

import example.tickets.messaging.Topics;
import org.junit.jupiter.api.Test;

class InfrastructureTest {

    private final Settings settings = TestInfrastructure.newSettings();

    @Test
    void schemasAndTopicCanBeCreatedAgain() {
        try (var topics = new Topics(settings)) {
            for (int i = 0; i < 2; i++) {
                try (var gate = Database.gateSide(settings.database());
                     var entry = Database.entrySide(settings.database())) {
                    gate.execute("SELECT * FROM gate.scans");
                    entry.execute("SELECT * FROM entry.processed_events, entry.consumed_tickets, entry.rejected_entries");
                }
                topics.createMissing();
            }
            assertTrue(topics.consumerHasCaughtUp());
        }
    }
}
