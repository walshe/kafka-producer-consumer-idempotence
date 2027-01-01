package example.tickets.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import example.tickets.Database;
import example.tickets.Scan;
import example.tickets.Settings;
import example.tickets.TestInfrastructure;
import example.tickets.gate.Gate;
import example.tickets.gate.ScanStore;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.Test;

class ScanRelayTest {

    private final Settings settings = TestInfrastructure.newSettings();

    @Test
    void publishesScanAndMarksIt() throws Exception {
        try (var database = Database.gateSide(settings.database())) {
            createTopic(settings);
            var store = new ScanStore(database);
            var scan = new Gate("North", store).scan("T-1");

            try (var relay = new ScanRelay(store, settings.bootstrapServers(), settings.topic())) {
                relay.publishPending();
                relay.publishPending(); // nothing left to do
            }

            assertEquals(List.of(scan), published(settings, "T-1"));
            assertEquals(List.of(), store.pending());
        }
    }

    @Test
    void crashBeforeMarkingPublishesTheSameEventAgain() throws Exception {
        try (var database = Database.gateSide(settings.database())) {
            createTopic(settings);
            var store = new ScanStore(database);
            var scan = new Gate("North", store).scan("T-1");

            try (var relay = new ScanRelay(store, settings.bootstrapServers(), settings.topic(), true, s -> {
                throw new IllegalStateException("crash");
            })) {
                assertThrows(IllegalStateException.class, relay::publishPending);
            }
            assertEquals(List.of(scan), store.pending());

            try (var relay = new ScanRelay(store, settings.bootstrapServers(), settings.topic())) {
                relay.publishPending();
            }
            assertEquals(List.of(scan, scan), published(settings, "T-1"));
            assertEquals(List.of(), store.pending());
        }
    }

    @Test
    void scansWaitForKafkaToRecover() throws Exception {
        try (var kafka = TestInfrastructure.newKafka()) {
            kafka.start();
            var outage = TestInfrastructure.newSettings(settings.database(), kafka);
            createTopic(outage);
            try (var database = Database.gateSide(outage.database())) {
                var store = new ScanStore(database);
                var docker = kafka.getDockerClient();
                try (var relay = new ScanRelay(store, outage.bootstrapServers(), outage.topic())) {
                    docker.pauseContainerCmd(kafka.getContainerId()).exec();
                    Scan scan;
                    try {
                        scan = new Gate("North", store).scan("T-1");
                        assertThrows(KafkaException.class, relay::publishPending);
                        assertEquals(List.of(scan), store.pending());
                    } finally {
                        docker.unpauseContainerCmd(kafka.getContainerId()).exec();
                    }

                    relay.publishPending();

                    assertEquals(List.of(), store.pending());
                    // A set, because Kafka may still have received the failed attempt.
                    assertEquals(Set.of(scan), Set.copyOf(published(outage, "T-1")));
                }
            }
        }
    }

    private static void createTopic(Settings settings) {
        try (var topics = new Topics(settings)) {
            topics.createMissing();
        }
    }

    private static List<Scan> published(Settings settings, String ticketId) throws Exception {
        var scans = new ArrayList<Scan>();
        for (var record : new TopicReader(settings.bootstrapServers(), settings.topic()).recordsOf(ticketId)) {
            scans.add(ScanJson.read(record.value()));
        }
        return scans;
    }
}
