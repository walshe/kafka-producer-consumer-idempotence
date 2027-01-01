package example.tickets.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import example.tickets.Scan;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.UUID;

/** The JSON form of a scan in the topic. */
final class ScanJson {

    private static final int MAX_LENGTH = 100; // as in gate.scans
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private ScanJson() {
    }

    static String write(Scan scan) {
        return MAPPER.createObjectNode()
                .put("eventId", scan.eventId().toString())
                .put("ticketId", scan.ticketId())
                .put("gate", scan.gate())
                .put("scannedAt", scan.scannedAt().toString())
                .toString();
    }

    /** Also refuses values the database could never store, because those would be retried forever. */
    static Scan read(String json) throws MalformedScanException {
        if (json == null) {
            throw new MalformedScanException("no value", null);
        }
        try {
            JsonNode node = MAPPER.readTree(json);
            return new Scan(UUID.fromString(text(node, "eventId")), text(node, "ticketId"), text(node, "gate"),
                    Instant.parse(text(node, "scannedAt")));
        } catch (JsonProcessingException e) {
            throw new MalformedScanException("not JSON", e);
        } catch (IllegalArgumentException | DateTimeException e) {
            throw new MalformedScanException(e.getMessage(), e);
        }
    }

    private static String text(JsonNode node, String field) throws MalformedScanException {
        JsonNode value = node.path(field);
        if (!value.isTextual() || value.textValue().isBlank() || value.textValue().length() > MAX_LENGTH
                || value.textValue().indexOf('\0') >= 0) {
            throw new MalformedScanException("missing or invalid " + field, null);
        }
        return value.textValue();
    }

    static final class MalformedScanException extends Exception {
        MalformedScanException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
