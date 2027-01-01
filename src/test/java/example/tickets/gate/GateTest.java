package example.tickets.gate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import example.tickets.Database;
import example.tickets.TestInfrastructure;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** No topic exists and no consumer runs here. ScanRelayTest covers scanning during a Kafka outage. */
class GateTest {

    private final Database database = Database.gateSide(TestInfrastructure.newSettings().database());
    private final ScanStore store = new ScanStore(database);

    @AfterEach
    void close() {
        database.close();
    }

    @Test
    void scanIsSavedAsPending() {
        var scan = new Gate("North", store).scan("T-1");

        assertEquals("T-1", scan.ticketId());
        assertEquals("North", scan.gate());
        assertEquals(List.of(scan), store.pending());
    }

    @Test
    void scansOfOneTicketHaveDifferentEventIds() {
        var first = new Gate("North", store).scan("T-1");
        var second = new Gate("South", store).scan("T-1");

        assertNotEquals(first.eventId(), second.eventId());
        assertEquals(List.of(first, second), store.pending());
    }
}
