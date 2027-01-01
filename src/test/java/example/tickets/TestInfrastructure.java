package example.tickets;

import example.tickets.Settings.DatabaseSettings;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * One set of containers for the whole test run, removed by Testcontainers when the JVM exits. Tests stay
 * independent because each gets its own database, topic and consumer group.
 */
public final class TestInfrastructure {

    private static final int PROXIED_PORT = 19093; // inside the container
    private static final AtomicInteger NEXT_PORT = new AtomicInteger(21_000);
    private static final int PROXY_PORT = freePort();

    public static final PostgreSQLContainer POSTGRES = newPostgres();
    public static final KafkaContainer KAFKA = newKafka();

    static {
        // One by one, on this thread. Startables would use others, and the listener's lambda cannot run there
        // until this class is initialized, so both would wait forever.
        POSTGRES.start();
        KAFKA.start();
    }

    private TestInfrastructure() {
    }

    public static PostgreSQLContainer newPostgres() {
        return new PostgreSQLContainer("postgres:18.7");
    }

    /** Like docker-compose.yml, with a second listener that sends clients to the proxy's port. */
    public static KafkaContainer newKafka() {
        var kafka = new KafkaContainer("apache/kafka:4.4.0")
                .withListener("0.0.0.0:" + PROXIED_PORT, () -> "127.0.0.1:" + PROXY_PORT)
                .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");
        kafka.addExposedPort(PROXIED_PORT);
        return kafka;
    }

    public static Settings newSettings() {
        return newSettings(newDatabase(POSTGRES), KAFKA);
    }

    public static Settings newSettings(DatabaseSettings database, KafkaContainer kafka) {
        return newSettings(database, kafka.getBootstrapServers(),
                new InetSocketAddress(kafka.getHost(), kafka.getMappedPort(PROXIED_PORT)));
    }

    public static Settings newSettings(DatabaseSettings database, String bootstrapServers,
                                       InetSocketAddress proxiedListener) {
        String suffix = UUID.randomUUID().toString();
        return new Settings(database, bootstrapServers, proxiedListener, PROXY_PORT,
                "scans-" + suffix, "group-" + suffix, Duration.ofMillis(50));
    }

    public static DatabaseSettings newDatabase(PostgreSQLContainer container) {
        String name = "test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = DriverManager.getConnection(
                container.getJdbcUrl(), container.getUsername(), container.getPassword());
             var statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE " + name);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
        return new DatabaseSettings("jdbc:postgresql://" + container.getHost() + ":"
                + container.getMappedPort(5432) + "/" + name, container.getUsername(), container.getPassword());
    }

    /** Below the range used for outgoing connections, so nothing takes the port between check and use. */
    public static int freePort() {
        while (true) {
            int port = NEXT_PORT.getAndIncrement();
            try (var socket = new ServerSocket(port, 1, InetAddress.getLoopbackAddress())) {
                return socket.getLocalPort();
            } catch (IOException e) {
                // In use, so try the next one.
            }
        }
    }
}
