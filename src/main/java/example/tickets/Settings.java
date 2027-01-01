package example.tickets;

import java.net.InetSocketAddress;
import java.time.Duration;

/** Everything that differs between the demo and the tests. */
public record Settings(
        DatabaseSettings database,
        String bootstrapServers,
        /** Kafka's second listener. It tells clients to connect to {@code proxyPort} instead. */
        InetSocketAddress proxiedListener,
        int proxyPort,
        String topic,
        String consumerGroup,
        /** Pause after the first failed attempt to process a scan. Doubles after each further one. */
        Duration retryPause) {

    public record DatabaseSettings(String url, String user, String password) {
    }

    /** Holds the records that the consumer gave up on. */
    public String deadLetterTopic() {
        return topic + "-dead-letter";
    }

    /** Matches docker-compose.yml. */
    public static Settings local() {
        return new Settings(
                new DatabaseSettings("jdbc:postgresql://127.0.0.1:35432/tickets", "tickets", "tickets"),
                "127.0.0.1:39092",
                new InetSocketAddress("127.0.0.1", 39093),
                39094,
                "ticket-scans",
                "festival-entry",
                Duration.ofMillis(200));
    }
}
