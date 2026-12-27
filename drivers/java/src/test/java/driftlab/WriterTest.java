package driftlab;

import static driftlab.DriverTest.READY_DEFAULTS;
import static driftlab.DriverTest.driveWith;
import static driftlab.DriverTest.json;
import static driftlab.DriverTest.setup;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import driftlab.DriverTest.Run;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Future;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.kafka.clients.producer.BufferExhaustedException;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** The writer's tests: what the driver reports of each value, and when. */
class WriterTest {
    /** The topic t with two partitions, so the tests can tell where a value went. */
    static final Cluster CLUSTER = new Cluster(null, List.of(), List.of(
            new PartitionInfo("t", 0, null, null, null),
            new PartitionInfo("t", 1, null, null, null)), Set.of(), Set.of());

    static final String SETUP =
            setup("defaults", "{}").replace("\"partitions\":1", "\"partitions\":2");
    static final String CLOSE = json("{'cmd':'close-writer'}");
    static final String CLOSED = json("{'event':'writer-closed'}");

    /** How many lines each of linesNeverMix's two threads writes. */
    static final int MANY = 20_000;

    static String publish(int value, int partition) {
        return json("{'cmd':'publish','value':%d,'partition':%d}").formatted(value, partition);
    }

    static String taken(int value) {
        return json("{'event':'taken','value':%d}").formatted(value);
    }

    /**
     * kafka-clients' MockProducer, which settles no record until it is closed. Then the test
     * settles them, as KafkaProducer's own close waits for every outcome still to come.
     */
    static class LateProducer extends MockProducer<String, String> {
        private final Consumer<LateProducer> settle;

        LateProducer(Consumer<LateProducer> settle) {
            super(CLUSTER, false, null, new StringSerializer(), new StringSerializer());
            this.settle = settle;
        }

        @Override
        public void close() {
            settle.accept(this);
            super.close();
        }
    }

    /**
     * Five values and what became of them: three acknowledged, one the broker timed out, and one
     * kafka-clients gave up on. Only the broker's timeout has a code. Every value goes to the
     * partition the runner gave it, as decimal text with no key.
     */
    @Test
    void reportsEachOutcome() throws IOException {
        LateProducer p = new LateProducer(late -> {
            late.completeNext();
            late.completeNext();
            late.completeNext();
            late.errorNext(Errors.REQUEST_TIMED_OUT.exception());
            late.errorNext(new TimeoutException("Expiring 1 record(s) for t-0:120000 ms"));
        });
        Run r = driveWith(config -> p, SETUP, publish(1, 0), publish(2, 1), publish(3, 0),
                publish(4, 1), publish(5, 0), CLOSE);
        assertNull(r.error());
        assertEquals(List.of(
                READY_DEFAULTS,
                taken(1), taken(2), taken(3), taken(4), taken(5),
                json("{'event':'ok','value':1,'partition':0,'offset':0}"),
                json("{'event':'ok','value':2,'partition':1,'offset':0}"),
                json("{'event':'ok','value':3,'partition':0,'offset':1}"),
                json("{'event':'info','value':4,'error':'org.apache.kafka.common.errors."
                        + "TimeoutException: The request timed out.','code':7}"),
                json("{'event':'info','value':5,'error':'org.apache.kafka.common.errors."
                        + "TimeoutException: Expiring 1 record(s) for t-0:120000 ms'}"),
                CLOSED), r.lines());
        assertEquals(List.of(
                new ProducerRecord<>("t", 0, null, "1"),
                new ProducerRecord<>("t", 1, null, "2"),
                new ProducerRecord<>("t", 0, null, "3"),
                new ProducerRecord<>("t", 1, null, "4"),
                new ProducerRecord<>("t", 0, null, "5")), p.history());
    }

    /**
     * Once kafka-clients' producer has failed for good, send buffers the record, throws, and the
     * record's callback still comes later. The value gets one outcome all the same, and the driver
     * goes on.
     */
    @Test
    void reportsAValueOnce() throws IOException {
        KafkaException failed = new KafkaException("we are in an error state");
        Run r = driveWith(config -> new LateProducer(late -> late.errorNext(failed)) {
            @Override
            public synchronized Future<RecordMetadata> send(
                    ProducerRecord<String, String> record, Callback callback) {
                super.send(record, callback);
                throw failed;
            }
        }, SETUP, publish(1, 0), CLOSE);
        assertNull(r.error());
        assertEquals(List.of(
                READY_DEFAULTS,
                json("{'event':'info','value':1,'error':'org.apache.kafka.common."
                        + "KafkaException: we are in an error state'}"),
                taken(1),
                CLOSED), r.lines());
    }

    /** An acknowledgement that doesn't say where the value is stored is no ok (rule 5). */
    @Test
    void noOffsetIsNoOk() throws IOException {
        Run r = driveWith(config -> new LateProducer(late -> { }) {
            @Override
            public synchronized Future<RecordMetadata> send(
                    ProducerRecord<String, String> record, Callback callback) {
                callback.onCompletion(
                        new RecordMetadata(new TopicPartition("t", 0), -1, 0, -1, -1, -1), null);
                return null;
            }
        }, SETUP, publish(1, 0), CLOSE);
        assertNull(r.error());
        assertEquals(List.of(
                READY_DEFAULTS,
                json("{'event':'info','value':1,'error':'acknowledged, but without an offset'}"),
                taken(1),
                CLOSED), r.lines());
    }

    /** A close that fails is an error of the producer's, about no one value. */
    @Test
    void closeFails() throws IOException {
        LateProducer p = new LateProducer(late -> { });
        p.closeException = new KafkaException("Failed to close kafka producer",
                new IllegalStateException("no such sensor"));
        Run r = driveWith(config -> p, SETUP, CLOSE);
        assertNull(r.error());
        assertEquals(List.of(
                READY_DEFAULTS,
                json("{'event':'error','process':'producer','error':"
                        + "'Failed to close kafka producer: no such sensor'}"),
                CLOSED), r.lines());
    }

    /**
     * An outcome that can't be written stops the driver at its next answer, though the callback
     * can't stop it itself. This stdout fails once, at the third line, value 1's ok, and works
     * again after it, so the driver has to remember.
     */
    @Test
    void lostOutcomeStopsTheDriver() {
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
        Driver d = new Driver(new Events(stdout), Driver.client(),
                config -> new LateProducer(LateProducer::completeNext),
                config -> new ReaderTest.Batches());
        byte[] stdin = String.join("\n", SETUP, publish(1, 0), CLOSE)
                .getBytes(StandardCharsets.UTF_8);
        IOException e = assertThrows(IOException.class,
                () -> d.serve(new ByteArrayInputStream(stdin)));
        assertEquals("Broken pipe", e.getMessage());
    }

    /**
     * The driver's main thread and kafka-clients' I/O thread write at the same time, and every line
     * still comes out whole (rule 7).
     */
    @Test
    void linesNeverMix() throws InterruptedException {
        ByteArrayOutputStream stdout = new ByteArrayOutputStream();
        Events out = new Events(stdout);
        Thread io = new Thread(() -> writeMany(out, "ok"));
        io.start();
        writeMany(out, "taken");
        io.join();
        List<String> lines = stdout.toString(StandardCharsets.UTF_8).lines().toList();
        for (String event : List.of("ok", "taken")) {
            String whole = json("\\{'event':'" + event + "','value':7}");
            assertEquals(MANY, lines.stream().filter(l -> l.matches(whole)).count(), event);
        }
        assertEquals(2 * MANY, lines.size());
    }

    private static void writeMany(Events out, String event) {
        for (int i = 0; i < MANY; i++) {
            try {
                out.write(out.event(event).put("value", 7));
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        }
    }

    /** Errors kafka-clients reports, and the code each gets: Kafka's number, or none. */
    static Stream<Arguments> codes() {
        return Stream.of(
                Arguments.of("the broker's timeout",
                        Errors.REQUEST_TIMED_OUT.exception(), 7),
                Arguments.of("no answer in request.timeout.ms",
                        Errors.REQUEST_TIMED_OUT.exception("Disconnected from node 2"), null),
                Arguments.of("delivery.timeout.ms",
                        new TimeoutException("Expiring 1 record(s) for t-0"), null),
                Arguments.of("a full buffer",
                        new BufferExhaustedException("Failed to allocate 16384 bytes"), null),
                Arguments.of("not the leader",
                        Errors.NOT_LEADER_OR_FOLLOWER.exception(), 6),
                Arguments.of("an unknown topic, with a message",
                        Errors.UNKNOWN_TOPIC_OR_PARTITION.exception("t-0"), 3),
                Arguments.of("a dropped connection",
                        Errors.NETWORK_EXCEPTION.exception("Disconnected from node 2"), 13),
                Arguments.of("the broker's unknown error",
                        Errors.UNKNOWN_SERVER_ERROR.exception(), -1),
                Arguments.of("an error with no number",
                        new KafkaException("we are in an error state"), null));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("codes")
    void givesKafkasNumber(String name, Exception error, Integer want) {
        assertEquals(want, Writer.kafkaCode(error), name);
    }
}
