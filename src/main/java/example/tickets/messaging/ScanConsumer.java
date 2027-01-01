package example.tickets.messaging;

import static java.nio.charset.StandardCharsets.UTF_8;

import example.tickets.Database.DatabaseException;
import example.tickets.Scan;
import example.tickets.Settings;
import example.tickets.entry.EntryStore;
import example.tickets.messaging.ScanJson.MalformedScanException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Processes scans, and commits each offset only after the scan's transaction. A crash in between delivers the scan
 * again, which {@link EntryStore} recognizes. The other order could lose it.
 *
 * <p>Several instances can run at the same time:
 * <ul>
 *   <li>They share a consumer group, so Kafka gives each partition to only one of them. Scans are keyed by ticket, so
 *       one instance gets all scans of a ticket, in order. Instances beyond the number of partitions stay idle.
 *   <li>When Kafka reassigns partitions, for example because an instance was too slow, two instances can briefly process
 *       the same scan. The primary keys used by {@link EntryStore} let only one of them take effect. The instance that
 *       lost the partition can no longer commit, and leaves the rest of it to the new owner.
 * </ul>
 *
 * <p>One instance is not thread-safe: call {@link #poll()} in a loop from one thread, and give each thread its own.
 */
public final class ScanConsumer implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(ScanConsumer.class);
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(100);
    private static final int MAX_ATTEMPTS = 3;
    /** Few enough to finish well within max.poll.interval.ms, even if every record needs all its attempts. */
    private static final int MAX_POLL_RECORDS = 50;

    private final EntryStore store;
    private final Duration retryPause;
    private final Consumer<Scan> beforeCommit;
    private final KafkaConsumer<String, String> consumer;
    private final String deadLetterTopic;
    private final KafkaProducer<String, String> deadLetterProducer;

    public ScanConsumer(Settings settings, EntryStore store) {
        this(settings, store, scan -> { });
    }

    /**
     * @param beforeCommit runs after a scan's transaction and before its offset is committed; throw from it to
     *                     simulate a crash, then discard this consumer
     */
    public ScanConsumer(Settings settings, EntryStore store, Consumer<Scan> beforeCommit) {
        this.store = store;
        this.retryPause = settings.retryPause();
        this.beforeCommit = beforeCommit;
        this.consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, settings.bootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, settings.consumerGroup(),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, MAX_POLL_RECORDS,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"));
        this.deadLetterTopic = settings.deadLetterTopic();
        this.deadLetterProducer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, settings.bootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.MAX_BLOCK_MS_CONFIG, 5_000,
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 3_000,
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 10_000));
        consumer.subscribe(List.of(settings.topic()));
    }

    /**
     * Processes the next records, if any.
     *
     * <p>In short, a retry means "try again right now", and {@code seek()} means "this cannot work at the moment, come
     * back to the same scan shortly". How failures are handled:
     * <ol>
     *   <li>A failed scan is tried up to {@value #MAX_ATTEMPTS} times, right here, with a pause that doubles each time.
     *   <li>If the scan itself is the problem, it then goes to the dead-letter topic, and the next one is processed.
     *   <li>If the database is the problem, the scan is fine and must not be given up. This consumer goes back to it with
     *       {@code seek()}, and the next call fetches it from Kafka again and starts a new round of attempts.
     * </ol>
     *
     * <p>{@code seek()} only moves the position in memory. The committed offset needs no reset, because it never moved
     * past the failed record. So a restarted consumer also begins there.
     *
     * <p>Why not loop here until the database is back? Kafka's {@code poll()} would not be called meanwhile. After
     * {@code max.poll.interval.ms} (5 minutes by default) Kafka would take this consumer for stuck and give its
     * partitions to another one.
     *
     * <p>Going back and waiting is a crude circuit breaker: no scan is lost, but a database that is down still gets
     * new attempts all the time. A real one would stop for longer, say 30 seconds, and then test the database with one
     * scan. It would still need the {@code seek()}, and it would have to keep calling Kafka's {@code poll()} while it
     * waits, with the partitions paused by {@code pause()} so that no records arrive. Partitions assigned in the
     * meantime must be paused too. That is worth having in production, where many consumers could otherwise overload a
     * database that is trying to recover. It is left out here because it has nothing to do with duplicates.
     */
    public void poll() {
        // Ask Kafka for the next records. Waits up to POLL_TIMEOUT, and may return none. The client now remembers a
        // position after these records, in memory only. What survives a restart is the offset committed in handle().
        var records = consumer.poll(POLL_TIMEOUT);
        boolean failed = false;

        // One call can return records from several partitions. Order only matters within a partition.
        for (TopicPartition partition : records.partitions()) {
            for (var record : records.records(partition)) {

                // Process the scan, with retries, and commit its offset. False means that the database or Kafka has a
                // problem, so this record has to be fetched again later.
                if (!handle(partition, record)) {

                    // Go back to this record, so that the next poll() returns it again. Without this, the client would
                    // carry on after it, and the scan would be skipped.
                    consumer.seek(partition, record.offset());
                    failed = true;

                    // Leave the rest of this partition for the next poll() too, to keep the order. This only ends the
                    // inner loop: the other partitions are still processed.
                    break;
                }
            }
        }

        // The database or Kafka has a problem, which is probably still there. Wait a moment before the next round.
        // This is where a circuit breaker would wait longer, see above.
        if (failed) {
            sleep(retryPause);
        }
    }

    /** Returns true if the record is done with and its offset committed, false if it must be fetched again. */
    private boolean handle(TopicPartition partition, ConsumerRecord<String, String> record) {
        try {
            try {
                Scan scan = ScanJson.read(record.value());
                processWithRetries(scan);
                beforeCommit.accept(scan);
            } catch (MalformedScanException e) {
                sendToDeadLetterTopic(record, e); // trying again cannot help
            } catch (DatabaseException e) {
                if (!e.isCausedByData()) {
                    LOG.warn("Database problem at {}@{}, staying there: {}", partition, record.offset(), e.getMessage());
                    return false;
                }
                sendToDeadLetterTopic(record, e);
            }
            // Only now is the record done with: it is either processed or safe in the dead-letter topic.
            consumer.commitSync(Map.of(partition, new OffsetAndMetadata(record.offset() + 1)));
            return true;
        } catch (CommitFailedException | RetriableException e) {
            // Kafka did not take the dead letter or the offset. Handling the record again is safe: a processed scan is
            // recognized by its event id. At worst, the dead-letter topic gets a second copy.
            LOG.warn("Kafka problem at {}@{}, staying there: {}", partition, record.offset(), e.getMessage());
            return false;
        }
    }

    /** Throws the last error if no attempt succeeds. Each attempt is a new transaction. */
    private void processWithRetries(Scan scan) {
        Duration pause = retryPause;
        for (int attempt = 1; ; attempt++) {
            try {
                store.process(scan);
                return;
            } catch (DatabaseException e) {
                if (attempt == MAX_ATTEMPTS) {
                    throw e;
                }
                LOG.warn("Attempt {} of {} failed for scan {}, next in {} ms: {}",
                        attempt, MAX_ATTEMPTS, scan.eventId(), pause.toMillis(), e.getMessage());
                sleep(pause);
                pause = pause.multipliedBy(2);
            }
        }
    }

    /** Sends the record unchanged, with the reason and its origin as headers, and waits for the acknowledgement. */
    private void sendToDeadLetterTopic(ConsumerRecord<String, String> record, Exception reason) {
        String origin = record.topic() + "-" + record.partition() + "@" + record.offset();
        LOG.warn("Sending {} to {}: {}", origin, deadLetterTopic, reason.getMessage());
        var deadLetter = new ProducerRecord<>(deadLetterTopic, record.key(), record.value());
        deadLetter.headers().add("error", String.valueOf(reason.getMessage()).getBytes(UTF_8));
        deadLetter.headers().add("origin", origin.getBytes(UTF_8));
        Topics.get(deadLetterProducer.send(deadLetter));
    }

    private static void sleep(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            throw new InterruptException(e); // also restores the interrupt flag
        }
    }

    @Override
    public void close() {
        deadLetterProducer.close();
        consumer.close();
    }
}
