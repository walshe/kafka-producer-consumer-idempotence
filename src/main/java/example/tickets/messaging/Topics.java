package example.tickets.messaging;

import example.tickets.InfrastructureException;
import example.tickets.Settings;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicExistsException;

/** Creates the topics, and tells how far the consumer group has read it. */
public final class Topics implements AutoCloseable {

    private static final int PARTITIONS = 3;
    private static final short REPLICAS = 1; // there is only one broker

    private final Settings settings;
    private final Admin admin;

    public Topics(Settings settings) {
        this.settings = settings;
        this.admin = Admin.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, settings.bootstrapServers(),
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 3_000,
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5_000));
    }

    public void createMissing() {
        try {
            for (String topic : List.of(settings.topic(), settings.deadLetterTopic())) {
                try {
                    get(admin.createTopics(List.of(new NewTopic(topic, PARTITIONS, REPLICAS))).all());
                } catch (TopicExistsException e) {
                    // Created by an earlier run.
                }
                waitUntilUsable(topic);
            }
        } catch (TimeoutException e) {
            throw new InfrastructureException("Cannot connect to Kafka at " + settings.bootstrapServers(), e);
        }
    }

    /** Kafka can confirm a new topic shortly before it accepts records. Asking for offsets retries until it does. */
    private void waitUntilUsable(String topic) {
        get(admin.listOffsets(IntStream.range(0, PARTITIONS)
                .mapToObj(partition -> new TopicPartition(topic, partition))
                .collect(Collectors.toMap(Function.identity(), partition -> OffsetSpec.latest()))).all());
    }

    /** True once the consumer group has committed every record in the topic. */
    public boolean consumerHasCaughtUp() {
        Map<TopicPartition, Long> start = offsets(OffsetSpec.earliest());
        Map<TopicPartition, Long> end = offsets(OffsetSpec.latest());
        Map<TopicPartition, OffsetAndMetadata> committed = get(
                admin.listConsumerGroupOffsets(settings.consumerGroup()).partitionsToOffsetAndMetadata());
        return end.entrySet().stream().allMatch(e -> {
            OffsetAndMetadata offset = committed.get(e.getKey());
            // Records before the start have expired, so nobody can be waiting for them.
            return Math.max(offset == null ? 0 : offset.offset(), start.get(e.getKey())) >= e.getValue();
        });
    }

    private Map<TopicPartition, Long> offsets(OffsetSpec spec) {
        String topic = settings.topic();
        var partitions = get(admin.describeTopics(List.of(topic)).allTopicNames()).get(topic).partitions().stream()
                .map(partition -> new TopicPartition(topic, partition.partition()))
                .collect(Collectors.toMap(Function.identity(), partition -> spec));
        return get(admin.listOffsets(partitions).all()).entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().offset()));
    }

    static <T> T get(Future<T> future) {
        try {
            return future.get();
        } catch (ExecutionException e) {
            throw e.getCause() instanceof KafkaException cause ? cause : new KafkaException(e.getCause());
        } catch (InterruptedException e) {
            throw new InterruptException(e); // also restores the interrupt flag
        }
    }

    @Override
    public void close() {
        admin.close();
    }
}
