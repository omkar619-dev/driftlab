package driftlab;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * kafka-clients' consumer, with a thread of its own to poll it, and what it needs to report what
 * it receives. KafkaConsumer lets only one thread use it at a time, so the threads take turns: the
 * driver's main thread has it until start has started the reading thread, and again once that
 * thread has ended. wakeup is the one call that may come from another thread at any time.
 */
final class Reader {
    /**
     * The longest one poll waits when there is nothing to read. poll returns as soon as there is
     * something, and wakeup ends it early, so nothing depends on the length.
     */
    private static final Duration POLL = Duration.ofSeconds(1);

    /** How long the reader waits after an error before it polls again, in milliseconds. */
    private static final long PAUSE = 100;

    private final Consumer<String, String> consumer;
    private final Events out;
    private final FutureTask<Void> reading = new FutureTask<>(this::read); // the thread's work
    private boolean stopped; // stop-reader has come

    Reader(Consumer<String, String> consumer, Events out) {
        this.consumer = consumer;
        this.out = out;
    }

    /**
     * kafka-clients' consumer settings: the client as it ships. With no group.id it joins no group
     * and commits nothing. The brokers, the client.id and the two deserializers serve the driver,
     * as in the producer's settings.
     *
     * <p>auto.offset.reset stays at latest, its default, though the driver reads from the start:
     * start seeks there itself. The setting then matters only if the log no longer holds the
     * reader's position, as after losing its last records. kafka-clients moves the position by
     * itself then, where with none it would throw, and the checker reports whatever that skips or
     * delivers again.
     */
    static Map<String, Object> config(List<String> brokers) {
        return Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers,
                ConsumerConfig.CLIENT_ID_CONFIG, Driver.CLIENT_ID,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    }

    /**
     * Starts reading every partition from its oldest offset, which in the run's fresh topic is 0,
     * and answers subscribed. seekToBeginning only notes where to start: its docs say it seeks
     * "only when poll(Duration) or position(TopicPartition) are called". So start asks for every
     * position, and by the time it answers, kafka-clients knows where each partition begins. A
     * partition whose start it can't find in a minute (default.api.timeout.ms) stops the driver.
     * The reading thread starts only once subscribed is written, so no deliver comes before it.
     */
    void start(String topic, int partitions) throws IOException {
        List<TopicPartition> all = new ArrayList<>();
        for (int p = 0; p < partitions; p++) {
            all.add(new TopicPartition(topic, p));
        }
        consumer.assign(all);
        consumer.seekToBeginning(all);
        for (TopicPartition p : all) {
            consumer.position(p);
        }
        out.write(out.event("subscribed"));
        Thread thread = new Thread(reading, "driftlab-reader");
        thread.setDaemon(true); // so it can't keep the driver alive if the main thread dies
        thread.start();
    }

    /**
     * Polls until stop wakes it, and reports every record. The records one poll returns share its
     * number, counted from 1 over the polls that returned any, as drivers/franzgo/faults counts
     * them.
     *
     * <p>kafka-clients deals with a lost leader or a dropped connection inside poll. An error that
     * comes out of poll is one it leaves to the program, and it is about no one value, so it
     * becomes an error event from the consumer. The reader then polls again, as every driver's
     * does, but only after a pause, so an error that comes back at once can't flood the history.
     */
    private Void read() throws IOException, InterruptedException {
        long polls = 0;
        while (true) {
            ConsumerRecords<String, String> records;
            try {
                records = consumer.poll(POLL);
            } catch (WakeupException e) {
                return null; // stop-reader has come
            } catch (RuntimeException e) {
                error(e.getClass().getName() + ": " + Driver.causes(e));
                Thread.sleep(PAUSE);
                continue;
            }
            if (records.isEmpty()) {
                continue;
            }
            polls++;
            for (ConsumerRecord<String, String> record : records) {
                deliver(record, polls);
            }
        }
    }

    /**
     * Reports one record: a deliver, with the position it was read from. A record that holds no
     * driftlab value, which none in the run's own topic should, is an error event instead.
     */
    private void deliver(ConsumerRecord<String, String> record, long poll) throws IOException {
        long value;
        try {
            value = Long.parseLong(record.value());
        } catch (NumberFormatException e) {
            value = 0; // no value: they start at 1
        }
        if (value < 1) {
            error("partition " + record.partition() + " offset " + record.offset()
                    + " holds \"" + record.value() + "\", not a driftlab value");
            return;
        }
        out.write(out.event("deliver").put("value", value).put("partition", record.partition())
                .put("offset", record.offset()).put("poll", poll));
    }

    /** Reports an error of the consumer's, about no one value. */
    private void error(String what) throws IOException {
        out.write(out.event("error").put("process", "consumer").put("error", what));
    }

    /**
     * Stops the reader, and answers reader-stopped once every record it received is reported.
     * wakeup makes the poll under way, or the next one, throw WakeupException. kafka-clients never
     * throws it in place of records it has already taken, so none is lost here. get then waits for
     * the reading thread to end. If anything but the wakeup ended it, such as a line that couldn't
     * be written, get throws that, and the driver stops. An error from close doesn't stop it, since
     * every delivery is reported by then: it becomes an error event from the consumer.
     */
    void stop() throws DriverException, IOException {
        if (stopped) {
            throw new DriverException("came twice");
        }
        stopped = true;
        consumer.wakeup();
        try {
            reading.get();
        } catch (ExecutionException | InterruptedException e) {
            throw new DriverException("the reading thread died: " + e.getMessage(), e);
        }
        try {
            consumer.close();
        } catch (KafkaException e) {
            error(Driver.causes(e));
        }
        out.write(out.event("reader-stopped"));
    }
}
