package example.tickets.entry;

import static example.tickets.entry.EntryStore.Result.ADMITTED;
import static example.tickets.entry.EntryStore.Result.REJECTED;
import static example.tickets.entry.EntryStore.Result.REPEATED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import example.tickets.Database;
import example.tickets.Database.DatabaseException;
import example.tickets.Scan;
import example.tickets.TestInfrastructure;
import example.tickets.entry.EntryStore.Result;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

class EntryStoreTest {

    private final Database database = Database.entrySide(TestInfrastructure.newSettings().database());
    private final EntryStore store = new EntryStore(database);

    @AfterEach
    void close() {
        database.close();
    }

    @Test
    void repeatedScanIsIgnored() {
        var scan = scan("North");

        assertEquals(ADMITTED, store.process(scan));
        assertEquals(REPEATED, store.process(scan));

        assertEntries(List.of("North"), List.of());
    }

    @Test
    void copiedTicketIsRejectedOnce() {
        var copy = scan("South");

        assertEquals(ADMITTED, store.process(scan("North")));
        assertEquals(REJECTED, store.process(copy));
        assertEquals(REPEATED, store.process(copy));

        assertEntries(List.of("North"), List.of("South"));
    }

    @RepeatedTest(10)
    void onlyOneOfSeveralConcurrentCopiesTakesEffect() throws Exception {
        var scan = scan("North");

        var results = processConcurrently(Collections.nCopies(5, scan));

        assertEquals(List.of(ADMITTED, REPEATED, REPEATED, REPEATED, REPEATED), results);
        assertEntries(List.of("North"), List.of());
    }

    @RepeatedTest(10)
    void onlyOneOfTwoConcurrentScansOfATicketIsAdmitted() throws Exception {
        var results = processConcurrently(List.of(scan("North"), scan("South")));

        assertEquals(List.of(ADMITTED, REJECTED), results);
        assertEquals(1, store.admittedAt("T-1").size());
        assertEquals(1, store.rejectedAt("T-1").size());
    }

    @Test
    void eventIsNotRecordedIfTheDecisionCannotBeStored() {
        var first = scan("North");
        var copy = scan("South");

        database.execute("ALTER TABLE entry.consumed_tickets ADD CONSTRAINT broken CHECK (false)");
        assertThrows(DatabaseException.class, () -> store.process(first));
        database.execute("ALTER TABLE entry.consumed_tickets DROP CONSTRAINT broken");
        assertEquals(ADMITTED, store.process(first));

        database.execute("ALTER TABLE entry.rejected_entries ADD CONSTRAINT broken CHECK (false)");
        assertThrows(DatabaseException.class, () -> store.process(copy));
        database.execute("ALTER TABLE entry.rejected_entries DROP CONSTRAINT broken");
        assertEquals(REJECTED, store.process(copy));
    }

    private static Scan scan(String gate) {
        return new Scan(UUID.randomUUID(), "T-1", gate, Instant.now());
    }

    private void assertEntries(List<String> admitted, List<String> rejected) {
        assertEquals(admitted, store.admittedAt("T-1"));
        assertEquals(rejected, store.rejectedAt("T-1"));
    }

    /** Starts all at the same moment. Returns the results sorted, because any of them may be first. */
    private List<Result> processConcurrently(List<Scan> scans) throws Exception {
        var barrier = new CyclicBarrier(scans.size());
        try (var executor = Executors.newFixedThreadPool(scans.size())) {
            var tasks = new ArrayList<Callable<Result>>();
            for (Scan scan : scans) {
                tasks.add(() -> {
                    barrier.await();
                    return store.process(scan);
                });
            }
            var results = new ArrayList<Result>();
            for (var future : executor.invokeAll(tasks)) {
                results.add(future.get());
            }
            Collections.sort(results);
            return results;
        }
    }
}
