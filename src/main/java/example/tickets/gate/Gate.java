package example.tickets.gate;

import example.tickets.Scan;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

/** Scans tickets. It only needs its own database, so it keeps working while Kafka or the consumer is down. */
public final class Gate {

    private final String name;
    private final ScanStore store;

    public Gate(String name, ScanStore store) {
        this.name = name;
        this.store = store;
    }

    public Scan scan(String ticketId) {
        // The event id is saved with the scan. If it were created while sending, a repeat would get a new one and
        // look like a copied ticket.
        var scan = new Scan(UUID.randomUUID(), ticketId, name,
                Instant.now().truncatedTo(ChronoUnit.MICROS)); // what PostgreSQL can store
        store.save(scan);
        return scan;
    }
}
