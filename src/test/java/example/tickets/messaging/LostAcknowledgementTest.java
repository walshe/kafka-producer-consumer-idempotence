package example.tickets.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import example.tickets.Database;
import example.tickets.TestInfrastructure;
import example.tickets.demo.ResponseDroppingProxy;
import example.tickets.gate.Gate;
import example.tickets.gate.ScanStore;
import java.util.List;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class LostAcknowledgementTest {

    @ParameterizedTest(name = "enable.idempotence={0}: {1} in the topic")
    @CsvSource({"false, 2", "true, 1"})
    void retryIsStoredOnceOnlyWithIdempotence(boolean enableIdempotence, int copies) {
        var settings = TestInfrastructure.newSettings();
        try (var database = Database.gateSide(settings.database());
             var topics = new Topics(settings);
             var proxy = new ResponseDroppingProxy(settings.proxyPort(), settings.proxiedListener())) {
            topics.createMissing();
            var store = new ScanStore(database);
            new Gate("North", store).scan("T-1");

            proxy.dropNextProduceResponse();
            try (var relay = new ScanRelay(store, proxy.address(), settings.topic(), enableIdempotence, s -> { })) {
                relay.publishPending();
            }

            assertFalse(proxy.isArmed(), "No acknowledgement was lost");
            assertEquals(copies, new TopicReader(settings.bootstrapServers(), settings.topic()).recordsOf("T-1").size());
            assertEquals(List.of(), store.pending());
        }
    }
}
