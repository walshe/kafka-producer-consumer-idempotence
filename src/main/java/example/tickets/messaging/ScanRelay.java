package example.tickets.messaging;

import example.tickets.Scan;
import example.tickets.gate.ScanStore;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Publishes pending scans at least once. A scan is marked only after Kafka has acknowledged it, so a crash in between
 * publishes it again. The other order could lose it.
 */
public final class ScanRelay implements AutoCloseable {

    private final ScanStore store;
    private final String topic;
    private final Consumer<Scan> beforeMarking;
    private final KafkaProducer<String, String> producer;

    public ScanRelay(ScanStore store, String bootstrapServers, String topic) {
        this(store, bootstrapServers, topic, true, scan -> { });
    }

    /**
     * @param enableIdempotence false only to show what happens without it
     * @param beforeMarking     runs between the acknowledgement and the mark; throw from it to simulate a crash
     */
    public ScanRelay(ScanStore store, String bootstrapServers, String topic, boolean enableIdempotence,
                     Consumer<Scan> beforeMarking) {
        this.store = store;
        this.topic = topic;
        this.beforeMarking = beforeMarking;
        this.producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.ACKS_CONFIG, "all",
                // The broker recognizes a batch this producer sends again and stores it once. It cannot recognize a
                // scan that the relay sends again.
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, enableIdempotence,
                // Give up soon during an outage. The scan stays pending, so nothing is lost.
                ProducerConfig.MAX_BLOCK_MS_CONFIG, 5_000,
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 3_000,
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 10_000));
    }

    /** Publishes one scan at a time, to keep their order. Throws if Kafka does not acknowledge one. */
    public void publishPending() {
        // Read the scans that are still PENDING in gate.scans, oldest first.
        for (Scan scan : store.pending()) {
            // Build the Kafka record. The key is the ticket id, so all scans of one ticket go to the same partition
            // and are processed in order. The value is the scan as JSON, including its event id.
            var record = new ProducerRecord<>(topic, scan.ticketId(), ScanJson.write(scan));

            // Hand the record to the Kafka client. This returns at once: a background thread does the sending.
            var acknowledgement = producer.send(record);

            // Wait until Kafka confirms that it has stored the record. If sending failed, this throws, and the scan
            // stays PENDING for the next run.
            Topics.get(acknowledgement);

            // Does nothing in normal use. The demo and tests throw from here to simulate a crash at the worst moment:
            // Kafka has the scan, but our database does not know it yet.
            beforeMarking.accept(scan);

            // Set the scan to PUBLISHED in gate.scans, so that it is not sent again.
            store.markPublished(scan.eventId());
        }
    }

    @Override
    public void close() {
        producer.close();
    }
}
