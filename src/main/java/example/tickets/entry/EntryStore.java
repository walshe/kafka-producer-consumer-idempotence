package example.tickets.entry;

import example.tickets.Database;
import example.tickets.Scan;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/** Decides who gets in. Safe to call with the same scan any number of times, also concurrently. */
public final class EntryStore {

    public enum Result {
        /** The ticket had not been used before. */
        ADMITTED,
        /** A different scan has already used the ticket. */
        REJECTED,
        /** This very scan has been processed before. Nothing was changed. */
        REPEATED
    }

    private final Database database;

    public EntryStore(Database database) {
        this.database = database;
    }

    /**
     * Asks two separate questions in one transaction: is this event new, and is this ticket unused? The order matters,
     * because a repeated scan would otherwise find its own ticket used and be rejected.
     *
     * <p>Each insert relies on a primary key. If two transactions insert the same key, the second waits for the first.
     */
    public Result process(Scan scan) {
        return database.inTransaction(connection -> {
            if (!insert(connection,
                    "INSERT INTO entry.processed_events (event_id) VALUES (?) ON CONFLICT DO NOTHING",
                    scan.eventId())) {
                return Result.REPEATED;
            }
            if (insert(connection, """
                    INSERT INTO entry.consumed_tickets (ticket_id, event_id, gate) VALUES (?, ?, ?)
                    ON CONFLICT (ticket_id) DO NOTHING""",
                    scan.ticketId(), scan.eventId(), scan.gate())) {
                return Result.ADMITTED;
            }
            insert(connection, "INSERT INTO entry.rejected_entries (event_id, ticket_id, gate) VALUES (?, ?, ?)",
                    scan.eventId(), scan.ticketId(), scan.gate());
            return Result.REJECTED;
        });
    }

    /** The gate that admitted the ticket. Empty if none has; never more than one. */
    public List<String> admittedAt(String ticketId) {
        return gates("SELECT gate FROM entry.consumed_tickets WHERE ticket_id = ?", ticketId);
    }

    /** The gate of every rejected scan of the ticket. */
    public List<String> rejectedAt(String ticketId) {
        return gates("SELECT gate FROM entry.rejected_entries WHERE ticket_id = ? ORDER BY gate", ticketId);
    }

    private List<String> gates(String sql, String ticketId) {
        return database.inTransaction(connection -> {
            try (var select = connection.prepareStatement(sql)) {
                select.setString(1, ticketId);
                try (var rows = select.executeQuery()) {
                    var gates = new ArrayList<String>();
                    while (rows.next()) {
                        gates.add(rows.getString(1));
                    }
                    return gates;
                }
            }
        });
    }

    /** Returns whether a row was inserted. */
    private static boolean insert(Connection connection, String sql, Object... values) throws SQLException {
        try (var insert = connection.prepareStatement(sql)) {
            for (int i = 0; i < values.length; i++) {
                insert.setObject(i + 1, values[i]);
            }
            return insert.executeUpdate() == 1;
        }
    }
}
