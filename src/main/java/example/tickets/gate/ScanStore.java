package example.tickets.gate;

import example.tickets.Database;
import example.tickets.Scan;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** The gate's scans. The table is also the outbox: a scan stays pending until Kafka has acknowledged it. */
public final class ScanStore {

    private final Database database;

    public ScanStore(Database database) {
        this.database = database;
    }

    public void save(Scan scan) {
        database.inTransaction(connection -> {
            try (var insert = connection.prepareStatement(
                    "INSERT INTO gate.scans (event_id, ticket_id, gate, scanned_at) VALUES (?, ?, ?, ?)")) {
                insert.setObject(1, scan.eventId());
                insert.setString(2, scan.ticketId());
                insert.setString(3, scan.gate());
                insert.setObject(4, scan.scannedAt().atOffset(ZoneOffset.UTC));
                return insert.executeUpdate();
            }
        });
    }

    /** In the order they were saved. */
    public List<Scan> pending() {
        return database.inTransaction(connection -> {
            try (var select = connection.prepareStatement("""
                    SELECT event_id, ticket_id, gate, scanned_at FROM gate.scans
                    WHERE status = 'PENDING' ORDER BY seq""");
                 var rows = select.executeQuery()) {
                var scans = new ArrayList<Scan>();
                while (rows.next()) {
                    scans.add(new Scan(rows.getObject(1, UUID.class), rows.getString(2), rows.getString(3),
                            rows.getObject(4, OffsetDateTime.class).toInstant()));
                }
                return scans;
            }
        });
    }

    public void markPublished(UUID eventId) {
        database.inTransaction(connection -> {
            try (var update = connection.prepareStatement(
                    "UPDATE gate.scans SET status = 'PUBLISHED' WHERE event_id = ?")) {
                update.setObject(1, eventId);
                return update.executeUpdate();
            }
        });
    }
}
