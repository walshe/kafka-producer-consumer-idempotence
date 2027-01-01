package example.tickets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import example.tickets.Settings.DatabaseSettings;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import org.junit.jupiter.api.Test;

class MainTest {

    private final ByteArrayOutputStream output = new ByteArrayOutputStream();

    @Test
    void demoCanBeRepeated() {
        var settings = TestInfrastructure.newSettings();

        assertEquals(0, run(settings), output::toString);
        assertEquals(0, run(settings), output::toString);
        assertFalse(output.toString().contains("UNEXPECTED"), output::toString);
    }

    @Test
    void unexpectedResultIsReported() {
        var settings = TestInfrastructure.newSettings();
        try (var entry = Database.entrySide(settings.database())) {
            // Rejections get lost without an error.
            entry.execute("CREATE RULE lose AS ON INSERT TO entry.rejected_entries DO INSTEAD NOTHING");
        }

        assertEquals(1, run(settings));
        assertTrue(output.toString().contains("UNEXPECTED: should be in topic 2, delivered 2, admitted 1, rejected 1"),
                output::toString);
    }

    @Test
    void missingDatabaseIsExplained() {
        var database = new DatabaseSettings(
                "jdbc:postgresql://127.0.0.1:" + TestInfrastructure.freePort() + "/tickets", "tickets", "tickets");

        assertEquals(1, run(TestInfrastructure.newSettings(database, TestInfrastructure.KAFKA)));
        assertExplained("Cannot connect to jdbc:postgresql:");
    }

    @Test
    void missingKafkaIsExplained() {
        var working = TestInfrastructure.newSettings();

        assertEquals(1, run(TestInfrastructure.newSettings(working.database(),
                "127.0.0.1:" + TestInfrastructure.freePort(), working.proxiedListener())));
        assertExplained("Cannot connect to Kafka at");
    }

    private int run(Settings settings) {
        return Main.run(settings, new PrintStream(output, true));
    }

    private void assertExplained(String problem) {
        assertTrue(output.toString().contains(problem), output::toString);
        assertTrue(output.toString().contains("docker compose up -d --wait"), output::toString);
    }
}
