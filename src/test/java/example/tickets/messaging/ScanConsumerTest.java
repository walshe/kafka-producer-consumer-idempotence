package example.tickets.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import example.tickets.Await;
import example.tickets.Database;
import example.tickets.Scan;
import example.tickets.Settings;
import example.tickets.TestInfrastructure;
import example.tickets.entry.EntryStore;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ScanConsumerTest {

    private final Settings settings = TestInfrastructure.newSettings();
    private final Topics topics = new Topics(settings);
    private final Database database = Database.entrySide(settings.database());
    private final EntryStore store = new EntryStore(database);
    private final List<Scan> delivered = new ArrayList<>();

    @BeforeEach
    void createTopic() {
        topics.createMissing();
    }

    @AfterEach
    void close() {
        database.close();
        topics.close();
    }

    @Test
    void crashBeforeCommitDeliversTheScanAgainWithoutEffect() throws Exception {
        var scan = scan("T-1");
        send("T-1", ScanJson.write(scan));

        try (var consumer = new ScanConsumer(settings, store, s -> {
            delivered.add(s);
            throw new IllegalStateException("crash");
        })) {
            assertThrows(IllegalStateException.class, () -> pollUntilCaughtUp(consumer));
        }
        assertEquals(List.of("North"), store.admittedAt("T-1"));
        assertFalse(topics.consumerHasCaughtUp());

        try (var consumer = new ScanConsumer(settings, store, delivered::add)) {
            pollUntilCaughtUp(consumer);
        }
        assertEquals(List.of(scan, scan), delivered);
        assertEquals(List.of("North"), store.admittedAt("T-1"));
        assertEquals(List.of(), store.rejectedAt("T-1"));
    }

    @Test
    void scansWaitForTheDatabaseToRecover() throws Exception {
        var scans = new ArrayList<Scan>();
        for (int i = 0; i < 10; i++) { // enough for several partitions
            var scan = scan("T-" + i);
            scans.add(scan);
            send(scan.ticketId(), ScanJson.write(scan));
        }

        try (var consumer = new ScanConsumer(settings, store, delivered::add)) {
            allowConnections(false);
            try {
                long end = System.nanoTime() + 5_000_000_000L; // long enough to receive records and use all attempts
                while (System.nanoTime() < end) {
                    consumer.poll();
                }
                assertEquals(List.of(), delivered);
                assertFalse(topics.consumerHasCaughtUp());
            } finally {
                allowConnections(true);
            }
            pollUntilCaughtUp(consumer);
        }

        assertEquals(10, delivered.size());
        for (Scan scan : scans) {
            assertEquals(List.of("North"), store.admittedAt(scan.ticketId()));
            assertEquals(List.of(), store.rejectedAt(scan.ticketId()));
            assertEquals(0, deadLetters(scan.ticketId()).size());
        }
    }

    @Test
    void malformedRecordsGoToTheDeadLetterTopic() throws Exception {
        var scan = scan("T-1");
        String valid = ScanJson.write(scan);
        // The same key puts all of them in the partition of the valid scan, before it.
        send("T-1", null);
        send("T-1", "");
        send("T-1", "not JSON");
        send("T-1", "[]");
        send("T-1", valid + "}");
        send("T-1", valid.replace(scan.eventId().toString(), "not-a-uuid"));
        send("T-1", valid.replace(scan.scannedAt().toString(), "yesterday"));
        send("T-1", valid.replace("\"North\"", "null"));
        send("T-1", valid.replace("North", "\\u0000")); // PostgreSQL cannot store it
        send("T-1", valid);

        try (var consumer = new ScanConsumer(settings, store, delivered::add)) {
            pollUntilCaughtUp(consumer);
        }

        assertEquals(List.of(scan), delivered);
        assertEquals(List.of("North"), store.admittedAt("T-1"));
        var deadLetters = deadLetters("T-1");
        assertEquals(9, deadLetters.size());
        assertEquals("not JSON", deadLetters.get(2).value());
        assertEquals("not JSON", header(deadLetters.get(2), "error"));
        assertTrue(header(deadLetters.get(2), "origin").endsWith("@2"));
    }

    @Test
    void scanThatFailsTwiceIsProcessedAtTheThirdAttempt() throws Exception {
        failAttempts(2);
        var scan = scan("T-1");
        send("T-1", ScanJson.write(scan));

        try (var consumer = new ScanConsumer(settings, store, delivered::add)) {
            pollUntilCaughtUp(consumer);
        }

        assertEquals(3, attempts());
        assertEquals(List.of(scan), delivered);
        assertEquals(List.of("North"), store.admittedAt("T-1"));
        assertEquals(0, deadLetters("T-1").size());
    }

    @Test
    void scanThatFailsThreeTimesGoesToTheDeadLetterTopic() throws Exception {
        failAttempts(3);
        var bad = scan("T-1");
        var good = scan("T-1");
        send("T-1", ScanJson.write(bad));
        send("T-1", ScanJson.write(good));

        try (var consumer = new ScanConsumer(settings, store, delivered::add)) {
            pollUntilCaughtUp(consumer);
        }

        assertEquals(4, attempts()); // three for the bad scan, one for the good
        assertEquals(List.of(good), delivered);
        assertEquals(List.of("North"), store.admittedAt("T-1"));
        assertEquals(List.of(), store.rejectedAt("T-1"));
        var deadLetters = deadLetters("T-1");
        assertEquals(1, deadLetters.size());
        assertEquals(ScanJson.write(bad), deadLetters.getFirst().value());
        assertTrue(header(deadLetters.getFirst(), "error").contains("simulated"));
    }

    /** Makes the first attempts fail as if the data were invalid. A sequence counts them, as it is not rolled back. */
    private void failAttempts(int count) {
        database.execute("CREATE SEQUENCE entry.attempts");
        database.execute("""
                CREATE FUNCTION entry.fail() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF nextval('entry.attempts') <= %d THEN
                        RAISE EXCEPTION 'simulated' USING ERRCODE = 'check_violation';
                    END IF;
                    RETURN NEW;
                END $$""".formatted(count));
        database.execute("""
                CREATE TRIGGER fail BEFORE INSERT ON entry.consumed_tickets
                FOR EACH ROW EXECUTE FUNCTION entry.fail()""");
    }

    private long attempts() {
        return database.inTransaction(connection -> {
            try (var statement = connection.createStatement();
                 var row = statement.executeQuery("SELECT last_value FROM entry.attempts")) {
                row.next();
                return row.getLong(1);
            }
        });
    }

    private List<ConsumerRecord<String, String>> deadLetters(String ticketId) {
        return new TopicReader(settings.bootstrapServers(), settings.deadLetterTopic()).recordsOf(ticketId);
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    private static Scan scan(String ticketId) {
        return new Scan(UUID.randomUUID(), ticketId, "North", Instant.parse("2027-01-01T12:00:00Z"));
    }

    private void pollUntilCaughtUp(ScanConsumer consumer) throws InterruptedException {
        Await.until("the consumer has caught up", () -> {
            consumer.poll();
            return topics.consumerHasCaughtUp();
        });
    }

    private void send(String key, String value) throws Exception {
        try (var producer = new KafkaProducer<String, String>(
                Map.of("bootstrap.servers", settings.bootstrapServers()),
                new StringSerializer(), new StringSerializer())) {
            producer.send(new ProducerRecord<>(settings.topic(), key, value)).get();
        }
    }

    /** Makes this test's database unavailable: open connections are cut and new ones refused. */
    private void allowConnections(boolean allowed) throws SQLException {
        var postgres = TestInfrastructure.POSTGRES;
        String url = settings.database().url();
        String name = url.substring(url.lastIndexOf('/') + 1);
        try (var connection = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
             var statement = connection.createStatement()) {
            statement.execute("ALTER DATABASE " + name + " ALLOW_CONNECTIONS " + allowed);
            if (!allowed) {
                statement.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '"
                        + name + "'");
            }
        }
    }
}
