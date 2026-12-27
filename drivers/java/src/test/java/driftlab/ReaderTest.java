package driftlab;

import static driftlab.DriverTest.BROKERS;
import static driftlab.DriverTest.READY_DEFAULTS;
import static driftlab.DriverTest.driveWith;
import static driftlab.DriverTest.json;
import static driftlab.WriterTest.SETUP;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import driftlab.DriverTest.Run;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.CorruptRecordException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The reader's tests: what the driver reports of each record, and when it says the reader has
 * stopped. A reader that never stops fails its test after ten seconds, and holds nothing up.
 */
@Timeout(10)
class ReaderTest {
    static final String SUBSCRIBE = json("{'cmd':'subscribe'}");
    static final String SUBSCRIBED = json("{'event':'subscribed'}");
    static final String STOP = json("{'cmd':'stop-reader'}");
    static final String STOPPED = json("{'event':'reader-stopped'}");

    static ConsumerRecord<String, String> record(int partition, long offset, String value) {
        return new ConsumerRecord<>("t", partition, offset, null, value);
    }

    static String deliver(int value, int partition, long offset, int poll) {
        return json("{'event':'deliver','value':%d,'partition':%d,'offset':%d,'poll':%d}")
                .formatted(value, partition, offset, poll);
    }

    static String error(String what) {
        return json("{'event':'error','process':'consumer','error':'%s'}").formatted(what);
    }

    /** What one poll of a Batches finds: the records, or the error, that it adds to it. */
    interface Step {
        void addTo(Batches b);
    }

    /**
     * kafka-clients' MockConsumer, on the topic t with two partitions, which start at offsets 0 and
     * 7. Each poll takes the next of its steps. After the last, a poll waits for wakeup, as
     * KafkaConsumer's does while there is nothing to read.
     *
     * <p>The mock has no reset policy, so it can't read a partition nobody gave it a position on.
     * Its wakeup waits for the last step, as the runner waits for the reader before it sends
     * stop-reader.
     */
    static class Batches extends MockConsumer<String, String> {
        private final CountDownLatch left; // the steps no poll has taken yet
        private final CountDownLatch woken = new CountDownLatch(1);

        Batches(Step... steps) {
            super("none");
            updateBeginningOffsets(Map.of(
                    new TopicPartition("t", 0), 0L, new TopicPartition("t", 1), 7L));
            left = new CountDownLatch(steps.length);
            for (Step step : steps) {
                schedulePollTask(() -> {
                    step.addTo(this);
                    left.countDown();
                });
            }
        }

        @Override
        public ConsumerRecords<String, String> poll(Duration timeout) {
            if (left.getCount() == 0) {
                await(woken);
            }
            return super.poll(timeout);
        }

        @Override
        public void wakeup() {
            await(left);
            super.wakeup();
            woken.countDown();
        }

        private static void await(CountDownLatch latch) {
            try {
                latch.await();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }
    }

    /** Runs the driver on these commands after a setup for two partitions, reading from c. */
    static Run read(MockConsumer<String, String> c, String... commands) throws IOException {
        List<String> all = new ArrayList<>(List.of(SETUP));
        all.addAll(List.of(commands));
        return driveWith(DriverTest::mockProducer, config -> c, all.toArray(String[]::new));
    }

    /**
     * Every partition is read from its oldest offset, and each record is reported with the position
     * it was read from. The records of one poll share its number, and a poll that returns none
     * takes no number.
     */
    @Test
    void reportsEveryRecord() throws IOException {
        Batches c = new Batches(
                b -> {
                    b.addRecord(record(0, 0, "1"));
                    b.addRecord(record(0, 1, "3"));
                },
                b -> { },
                b -> b.addRecord(record(1, 7, "2")));
        Run r = read(c, SUBSCRIBE, STOP);
        assertNull(r.error());
        assertEquals(List.of(
                READY_DEFAULTS,
                SUBSCRIBED,
                deliver(1, 0, 0, 1),
                deliver(3, 0, 1, 1),
                deliver(2, 1, 7, 2),
                STOPPED), r.lines());
        assertTrue(c.closed());
    }

    /**
     * reader-stopped comes after the last delivery, even when stop-reader arrives while the reader
     * is still working through what one poll returned. Here the poll's second record takes the
     * reader a fifth of a second, long enough for an answer that doesn't wait to come first.
     */
    @Test
    void stopsOnceAllIsReported() throws IOException {
        Run r = read(new Batches(b -> {
            b.addRecord(record(0, 0, "1"));
            b.addRecord(new ConsumerRecord<>("t", 0, 1, null, "2") {
                @Override
                public String value() {
                    LockSupport.parkNanos(200_000_000);
                    return super.value();
                }
            });
        }), SUBSCRIBE, STOP);
        assertNull(r.error());
        assertEquals(List.of(
                READY_DEFAULTS,
                SUBSCRIBED,
                deliver(1, 0, 0, 1),
                deliver(2, 0, 1, 1),
                STOPPED), r.lines());
    }

    /**
     * An error out of poll is reported, with its cause, and the reader goes on, after a pause of a
     * tenth of a second.
     */
    @Test
    void goesOnAfterAnError() throws IOException {
        long began = System.nanoTime();
        Run r = read(new Batches(
                b -> b.addRecord(record(0, 0, "1")),
                b -> b.setPollException(new KafkaException("Received exception when fetching "
                        + "the next record from t-0", new CorruptRecordException("bad checksum"))),
                b -> b.addRecord(record(0, 1, "2"))), SUBSCRIBE, STOP);
        assertNull(r.error());
        assertEquals(List.of(
                READY_DEFAULTS,
                SUBSCRIBED,
                deliver(1, 0, 0, 1),
                error("org.apache.kafka.common.KafkaException: Received exception when fetching "
                        + "the next record from t-0: bad checksum"),
                deliver(2, 0, 1, 2),
                STOPPED), r.lines());
        assertTrue(System.nanoTime() - began >= 100_000_000, "no pause");
    }

    /** A record that holds no driftlab value is an error, and the next one is read as usual. */
    @Test
    void notADriftlabValue() throws IOException {
        Run r = read(new Batches(b -> {
            b.addRecord(record(0, 0, "hello"));
            b.addRecord(record(0, 1, null));
            b.addRecord(record(0, 2, "0"));
            b.addRecord(record(0, 3, "4"));
        }), SUBSCRIBE, STOP);
        assertNull(r.error());
        assertEquals(List.of(
                READY_DEFAULTS,
                SUBSCRIBED,
                error("partition 0 offset 0 holds \\\"hello\\\", not a driftlab value"),
                error("partition 0 offset 1 holds \\\"null\\\", not a driftlab value"),
                error("partition 0 offset 2 holds \\\"0\\\", not a driftlab value"),
                deliver(4, 0, 3, 1),
                STOPPED), r.lines());
    }

    /** A close that fails is an error of the consumer's, and doesn't stop the driver. */
    @Test
    void closeFails() throws IOException {
        Run r = read(new Batches(b -> b.addRecord(record(0, 0, "1"))) {
            @Override
            public void close() {
                throw new KafkaException("Failed to close kafka consumer",
                        new IllegalStateException("no such sensor"));
            }
        }, SUBSCRIBE, STOP);
        assertNull(r.error());
        assertEquals(List.of(
                READY_DEFAULTS,
                SUBSCRIBED,
                deliver(1, 0, 0, 1),
                error("Failed to close kafka consumer: no such sensor"),
                STOPPED), r.lines());
    }

    /**
     * A partition whose start kafka-clients can't find stops the driver, before it has said that
     * the reader started.
     */
    @Test
    void subscribeStopsOnKafkasError() throws IOException {
        Run r = read(new Batches() {
            @Override
            public synchronized long position(TopicPartition partition) {
                throw new TimeoutException("Timeout of 60000ms expired before the position for "
                        + "partition " + partition + " could be determined");
            }
        }, SUBSCRIBE);
        assertNotNull(r.error());
        assertEquals("command \"subscribe\": starting kafka-clients' consumer: Timeout of 60000ms "
                + "expired before the position for partition t-0 could be determined",
                r.error().getMessage());
        assertEquals(List.of(READY_DEFAULTS), r.lines());
    }

    /**
     * A delivery that can't be written ends the reading thread, and stops the driver at
     * stop-reader. This stdout fails once, at the third line, value 1's deliver.
     */
    @Test
    void lostDeliveryStopsTheDriver() {
        OutputStream stdout = new ByteArrayOutputStream() {
            private int lines;

            @Override
            public void flush() throws IOException {
                lines++;
                if (lines == 3) {
                    throw new IOException("Broken pipe");
                }
            }
        };
        Driver d = new Driver(new Events(stdout), Driver.client(), DriverTest::mockProducer,
                config -> new Batches(b -> b.addRecord(record(0, 0, "1"))));
        byte[] stdin = String.join("\n", SETUP, SUBSCRIBE, STOP).getBytes(StandardCharsets.UTF_8);
        DriverException e = assertThrows(DriverException.class,
                () -> d.serve(new ByteArrayInputStream(stdin)));
        assertEquals("command \"stop-reader\": the reading thread died: "
                + "java.io.IOException: Broken pipe", e.getMessage());
    }

    /**
     * The consumer is kafka-clients as it ships. kafka-clients' own ConsumerConfig accepts the
     * settings, and says what they make of it: no group, and no commits.
     */
    @Test
    void consumerAsItShips() throws IOException {
        List<Map<String, Object>> consumers = new ArrayList<>();
        Run r = driveWith(DriverTest::mockProducer, config -> {
            consumers.add(config);
            return new Batches();
        }, SETUP, SUBSCRIBE, STOP);
        assertNull(r.error());
        assertEquals(List.of(Map.of(
                "bootstrap.servers", BROKERS,
                "client.id", "driftlab-java",
                "key.deserializer", StringDeserializer.class,
                "value.deserializer", StringDeserializer.class)), consumers);
        ConsumerConfig c = new ConsumerConfig(consumers.get(0));
        assertNull(c.getString(ConsumerConfig.GROUP_ID_CONFIG));
        assertEquals(false, c.getBoolean(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG));
    }
}
