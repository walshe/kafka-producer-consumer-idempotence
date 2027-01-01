package example.tickets;

import java.time.Instant;
import java.util.UUID;

/**
 * One scan of a ticket at a gate. Every scan has its own event id, and every copy of that scan keeps it. That is how
 * the consumer tells a repeated event from a ticket that was scanned twice.
 */
public record Scan(UUID eventId, String ticketId, String gate, Instant scannedAt) {
}
