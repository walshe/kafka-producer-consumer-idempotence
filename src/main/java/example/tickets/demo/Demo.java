package example.tickets.demo;

import example.tickets.Database;
import example.tickets.Scan;
import example.tickets.Settings;
import example.tickets.entry.EntryStore;
import example.tickets.gate.Gate;
import example.tickets.gate.ScanStore;
import example.tickets.messaging.ScanConsumer;
import example.tickets.messaging.ScanRelay;
import example.tickets.messaging.TopicReader;
import example.tickets.messaging.Topics;
import java.io.PrintStream;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;

/** Causes each kind of duplicate and checks what became of it. Everything runs on one thread, step by step. */
public final class Demo implements AutoCloseable {

    private static final Duration TIMEOUT = Duration.ofSeconds(60);
    private static final Consumer<Scan> NO_CRASH = scan -> { };

    private final Settings settings;
    private final PrintStream out;
    private final Topics topics;
    private final Database gateDatabase;
    private final Database entryDatabase;
    private final ResponseDroppingProxy proxy;
    private final ScanStore scans;
    private final EntryStore entries;
    private final Gate north;
    private final Gate south;

    /** New for each run, so that tickets used by an earlier run do not matter. */
    private final String run = UUID.randomUUID().toString().substring(0, 8);
    private final Map<String, Integer> deliveries = new HashMap<>();
    private boolean asExpected = true;

    /** What happened to one ticket. */
    private record Outcome(int inTopic, int delivered, int admitted, int rejected) {
        @Override
        public String toString() {
            return "in topic %d, delivered %d, admitted %d, rejected %d"
                    .formatted(inTopic, delivered, admitted, rejected);
        }
    }

    private static final class SimulatedCrash extends RuntimeException {
    }

    public Demo(Settings settings, PrintStream out) {
        this.settings = settings;
        this.out = out;
        Topics openedTopics = null;
        Database openedGate = null;
        Database openedEntry = null;
        try {
            openedGate = Database.gateSide(settings.database());
            openedEntry = Database.entrySide(settings.database());
            openedTopics = new Topics(settings);
            openedTopics.createMissing();
            proxy = new ResponseDroppingProxy(settings.proxyPort(), settings.proxiedListener());
        } catch (RuntimeException e) {
            closeAll(openedTopics, openedEntry, openedGate);
            throw e;
        }
        topics = openedTopics;
        gateDatabase = openedGate;
        entryDatabase = openedEntry;
        scans = new ScanStore(gateDatabase);
        entries = new EntryStore(entryDatabase);
        north = new Gate("North", scans);
        south = new Gate("South", scans);
    }

    /** Returns whether every step had the expected result. */
    public boolean run() {
        // An interrupted run may have left scans behind. They must not get mixed up with the steps below.
        publish();
        consume();

        normalFlow();
        lostAcknowledgement(false);
        lostAcknowledgement(true);
        relayCrash();
        consumerCrash();
        copiedTicket();

        out.println();
        out.println(asExpected ? "All steps had the expected result." : "Some steps had an UNEXPECTED result.");
        return asExpected;
    }

    private void normalFlow() {
        title("1. Normal flow: two visitors, two tickets");
        String first = ticket("normal-1");
        String second = ticket("normal-2");
        north.scan(first);
        south.scan(second);
        publish();
        consume();
        check(first, new Outcome(1, 1, 1, 0));
        check(second, new Outcome(1, 1, 1, 0));
    }

    private void lostAcknowledgement(boolean enableIdempotence) {
        title("2%s. Lost acknowledgement, enable.idempotence=%s"
                .formatted(enableIdempotence ? "b" : "a", enableIdempotence));
        String ticket = ticket("lost-ack-" + enableIdempotence);
        north.scan(ticket);
        proxy.dropNextProduceResponse();
        try (var relay = new ScanRelay(scans, proxy.address(), settings.topic(), enableIdempotence, NO_CRASH)) {
            relay.publishPending();
        }
        if (proxy.isArmed()) {
            unexpected("no acknowledgement was lost");
        }
        consume();
        if (enableIdempotence) {
            explain("The client sent the scan twice, and Kafka stored it once.");
            check(ticket, new Outcome(1, 1, 1, 0));
        } else {
            explain("The client sent the scan twice, and Kafka stored both. The consumer recognized the event id.");
            check(ticket, new Outcome(2, 2, 1, 0));
        }
    }

    private void relayCrash() {
        title("3. The relay crashes after sending, before marking the scan");
        String ticket = ticket("relay-crash");
        north.scan(ticket);
        try (var relay = new ScanRelay(scans, settings.bootstrapServers(), settings.topic(), true, scan -> {
            throw new SimulatedCrash();
        })) {
            relay.publishPending();
            unexpected("the relay did not crash");
        } catch (SimulatedCrash e) {
            explain("Relay crashed. A new one finds the scan still pending and sends it again.");
        }
        publish();
        consume();
        explain("enable.idempotence cannot help: to Kafka this is a new record. The consumer recognized the event id.");
        check(ticket, new Outcome(2, 2, 1, 0));
    }

    private void consumerCrash() {
        title("4. The consumer crashes after its transaction, before committing the offset");
        String ticket = ticket("consumer-crash");
        north.scan(ticket);
        publish();
        try (var consumer = newConsumer(scan -> {
            throw new SimulatedCrash();
        })) {
            pollUntilCaughtUp(consumer);
            unexpected("the consumer did not crash");
        } catch (SimulatedCrash e) {
            explain("Consumer crashed. Kafka delivers the scan again to a new one.");
        }
        consume();
        explain("There is no second copy to prevent. The consumer recognized the event id.");
        check(ticket, new Outcome(1, 2, 1, 0));
    }

    private void copiedTicket() {
        title("5. A copied ticket is scanned at two gates");
        String ticket = ticket("copied");
        north.scan(ticket);
        south.scan(ticket);
        publish();
        consume();
        explain("Two real scans with their own event ids. The consumed ticket gives the copy away.");
        check(ticket, new Outcome(2, 2, 1, 1));
    }

    private void publish() {
        try (var relay = new ScanRelay(scans, settings.bootstrapServers(), settings.topic())) {
            relay.publishPending();
        }
    }

    private void consume() {
        try (var consumer = newConsumer(NO_CRASH)) {
            pollUntilCaughtUp(consumer);
        }
    }

    private ScanConsumer newConsumer(Consumer<Scan> beforeCommit) {
        return new ScanConsumer(settings, entries, scan -> {
            deliveries.merge(scan.ticketId(), 1, Integer::sum);
            beforeCommit.accept(scan);
        });
    }

    private void pollUntilCaughtUp(ScanConsumer consumer) {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!topics.consumerHasCaughtUp()) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("The consumer did not catch up within " + TIMEOUT.toSeconds() + " s");
            }
            consumer.poll();
        }
    }

    private void check(String ticket, Outcome expected) {
        var topic = new TopicReader(settings.bootstrapServers(), settings.topic());
        var actual = new Outcome(topic.recordsOf(ticket).size(),
                deliveries.getOrDefault(ticket, 0),
                entries.admittedAt(ticket).size(),
                entries.rejectedAt(ticket).size());
        out.println("   " + ticket + ": " + actual);
        if (!actual.equals(expected)) {
            unexpected("should be " + expected);
        }
    }

    private void unexpected(String problem) {
        asExpected = false;
        out.println("   UNEXPECTED: " + problem);
    }

    private void title(String title) {
        out.println();
        out.println(title);
    }

    private void explain(String text) {
        out.println("   " + text);
    }

    private String ticket(String name) {
        return name + "-" + run;
    }

    @Override
    public void close() {
        closeAll(proxy, topics, entryDatabase, gateDatabase);
    }

    private static void closeAll(AutoCloseable... resources) {
        for (AutoCloseable resource : resources) {
            try (resource) {
                // Closing is all there is to do. Null is allowed.
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }
    }
}
