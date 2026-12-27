package driftlab;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.UnknownServerException;
import org.apache.kafka.common.protocol.Errors;

/**
 * kafka-clients' producer, with what it needs to hand each value over and to report what becomes
 * of it. The driver's main thread calls publish and close. Most outcomes arrive on kafka-clients'
 * own I/O thread, and Events keeps the two threads' lines apart.
 */
final class Writer {
    private final Producer<String, String> producer;
    private final Events out;
    private final String topic;
    private final int partitions;
    private boolean closed; // close-writer has come

    Writer(Producer<String, String> producer, Events out, String topic, int partitions) {
        this.producer = producer;
        this.out = out;
        this.topic = topic;
        this.partitions = partitions;
    }

    /**
     * Hands one value to kafka-clients' producer, for the partition the runner gave it, and
     * answers taken once send has returned. The value goes as decimal text with no key (rule 4).
     * send returns as soon as the record is in the producer's buffer. It waits only for the
     * topic's metadata, before the first record, and for room in a full buffer, a minute at most
     * (max.block.ms).
     */
    void publish(long value, int partition) throws DriverException, IOException {
        if (closed) {
            throw new DriverException("came after close-writer");
        }
        if (value < 1) {
            throw new DriverException("values start at 1");
        }
        if (partition < 0 || partition >= partitions) {
            throw new DriverException("partition " + partition
                    + ", but the topic's partitions run from 0 to " + (partitions - 1));
        }
        ProducerRecord<String, String> record =
                new ProducerRecord<>(topic, partition, null, Long.toString(value));
        Outcome outcome = new Outcome(value);
        try {
            producer.send(record, outcome);
        } catch (KafkaException e) {
            // send hands the callback an error of Kafka's own (an ApiException), and throws any
            // other. It is still about this one value.
            outcome.onCompletion(null, e);
        }
        out.write(out.event("taken").put("value", value));
    }

    /**
     * What becomes of one value (rule 5): an ok, with the partition and offset the broker
     * acknowledged, or an info, when that isn't known.
     *
     * <p>A failure is always an info, never a fail. The docs of kafka-clients' Callback list
     * errors after which "the message will never be sent", but UnknownServerException is one of
     * them, and that is a broker's answer to a request that carried the record. So the docs promise
     * no other attempt, not that no broker stored the first one.
     *
     * <p>No error isn't always an ok, either. A broker that has a batch already, but no longer
     * knows where, answers DUPLICATE_SEQUENCE_NUMBER, and kafka-clients reports that as a success
     * with no offset.
     */
    private final class Outcome implements Callback {
        private final long value;
        private final AtomicBoolean reported = new AtomicBoolean();

        Outcome(long value) {
            this.value = value;
        }

        /**
         * Reports the outcome, the first time it is called. kafka-clients can speak of one value
         * twice: once its producer has failed for good, send puts the record in the buffer, then
         * throws, and the record's callback still comes when the buffer is thrown away.
         *
         * <p>A line that can't be written isn't lost here: Events keeps the error, and the next
         * answer, taken or writer-closed, stops the driver with it.
         */
        @Override
        public void onCompletion(RecordMetadata position, Exception error) {
            if (reported.getAndSet(true)) {
                return;
            }
            ObjectNode line;
            if (error != null) {
                line = out.event("info").put("value", value).put("error", error.toString());
                Integer code = kafkaCode(error);
                if (code != null) {
                    line.put("code", code);
                }
            } else if (!position.hasOffset()) {
                line = out.event("info").put("value", value)
                        .put("error", "acknowledged, but without an offset");
            } else {
                line = out.event("ok").put("value", value)
                        .put("partition", position.partition()).put("offset", position.offset());
            }
            try {
                out.write(line);
            } catch (IOException e) {
                // Events keeps it for the next answer.
            }
        }
    }

    /**
     * Kafka's error number for an error kafka-clients reported, such as 6 for
     * NOT_LEADER_OR_FOLLOWER, or null for an error that has none. The numbers are kafka-clients'
     * own, from Errors, which finds one by the exception's class, and calls whatever it doesn't
     * know UNKNOWN_SERVER_ERROR.
     *
     * <p>A 7 has to be the broker's own answer, REQUEST_TIMED_OUT: the runner takes one as evidence
     * that the broker gave up waiting for its followers. But kafka-clients uses the same class,
     * TimeoutException, when its own time runs out, as when delivery.timeout.ms has passed. A
     * broker's answer comes without a message, and Errors then gives the one exception it keeps
     * for that number, so only that very exception gets the 7.
     */
    static Integer kafkaCode(Exception e) {
        Errors found = Errors.forException(e);
        boolean unknown = found == Errors.UNKNOWN_SERVER_ERROR
                && !(e instanceof UnknownServerException);
        boolean ownTimeout = found == Errors.REQUEST_TIMED_OUT && e != found.exception();
        return unknown || ownTimeout ? null : Integer.valueOf(found.code());
    }

    /**
     * Closes kafka-clients' producer, which first sends whatever it still holds, and answers
     * writer-closed once every value's outcome has been reported: close returns only after the
     * I/O thread has ended, and by then it has called every callback. A record that can't be
     * delivered holds it up for about two minutes (delivery.timeout.ms). If close fails, that is
     * about no one value, so it becomes an error event from the producer.
     */
    void close() throws DriverException, IOException {
        if (closed) {
            throw new DriverException("came twice");
        }
        closed = true;
        try {
            producer.close();
        } catch (KafkaException e) {
            out.write(out.event("error").put("process", "producer")
                    .put("error", Driver.causes(e)));
        }
        out.write(out.event("writer-closed"));
    }
}
