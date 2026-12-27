"""driftlab's Python driver: kafka-python, and nothing more (DESIGN.md, Driver split).

The runner, bin/driftlab-run, starts it as a child process and does everything else, from
creating the topic to the faults and the final read. The runner writes commands on the driver's
stdin, and the driver answers them on its stdout, one JSON object per line. An error that stops
the driver goes to stderr, never stdout, and so does kafka-python's own log.
"""

import json
import logging
import os
import sys
import threading
import traceback

import kafka
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.errors import BrokerResponseError, KafkaError, RequestTimedOutError

# The protocol this driver speaks. setup carries the runner's number, and a driver refuses a
# number it doesn't know (DESIGN.md, What stays).
PROTOCOL = 1

# The name the driver goes by in kafka-python's log, and in the brokers'.
CLIENT_ID = "driftlab-python"

# The producer settings that ready shows, by kafka-python's own names. They decide what a crash
# can cost: the two that acks-one changes, and three that say how many requests may be in flight,
# and how many times and for how long a value is tried.
SHOWN = (
    "acks",
    "enable_idempotence",
    "max_in_flight_requests_per_connection",
    "retries",
    "delivery_timeout_ms",
)


class DriverError(Exception):
    """Something the driver can't carry out. It stops the driver, which says why on stderr."""


class Events:
    """Writes the driver's events, one JSON object per line.

    Every line is written under one lock, so lines from two threads never mix (rule 7), and
    flushed as soon as it is written, so none waits in a buffer (rule 1).
    """

    def __init__(self, out):
        self._out = out  # stdout, or a buffer in the tests
        self._lock = threading.Lock()
        self._failed = None  # the first write that failed, if one has

    def write(self, event, **fields):
        """Writes one event. Once a write has failed, every later one fails too.

        Outcomes are written on kafka-python's own thread, and kafka-python logs an error raised
        there and carries on. This is how the error still reaches the next answer, which stops
        the driver.
        """
        line = json.dumps({"event": event, **fields}, separators=(",", ":")) + "\n"
        with self._lock:
            if self._failed is None:
                try:
                    self._out.write(line.encode())
                    self._out.flush()
                    return
                except OSError as e:
                    self._failed = e
            raise DriverError(f"writing {event}: {self._failed}")


class Driver:
    """Carries out the runner's commands.

    new_producer and new_consumer make kafka-python's two clients from their settings: its own
    classes, or the tests' stand-ins for them.
    """

    def __init__(self, out, new_producer=KafkaProducer, new_consumer=KafkaConsumer):
        self._events = Events(out)
        self._new_producer = new_producer
        self._new_consumer = new_consumer
        self._brokers = None  # these three come with setup
        self._topic = None
        self._partitions = None
        self._writer = None  # kafka-python's producer, which setup makes
        self._reader = None  # kafka-python's consumer, which subscribe makes

    def serve(self, lines):
        """Reads the runner's commands, one per line, and carries out each in turn.

        It returns once the lines end, as stdin does when the runner closes it or dies (rule 8).
        At a line it can't carry out, it raises, saying which line or command it was and why.
        """
        for line in lines:
            try:
                command = json.loads(line)
            except ValueError as e:
                raise DriverError(f"reading {line!r}: {e}") from e
            if not isinstance(command, dict):
                raise DriverError(f"reading {line!r}: not a command")
            name = command.get("cmd")
            try:
                self._run(name, command)
            except DriverError as e:
                raise DriverError(f"command {name!r}: {e}") from e

    def _run(self, name, command):
        """Carries out one command. setup comes first, and only once (rule 8)."""
        if name == "setup":
            self._set_up(command)
        elif self._writer is None:
            raise DriverError("came before setup")
        elif name == "subscribe":
            self._subscribe()
        elif name == "publish":
            self._writer.publish(field(command, "value"), field(command, "partition"))
        elif name == "close-writer":
            self._writer.close()
        elif name == "stop-reader":
            if self._reader is None:
                raise DriverError("came before subscribe")
            self._reader.stop()
        else:
            raise DriverError("no such command")

    def _set_up(self, command):
        """Makes kafka-python's producer, with the named set of settings, and answers ready.

        ready gives the driver's name, the kafka-python it loaded, and the settings in force,
        which it reads from the producer itself. Nothing is written before it, so it is the first
        line (rule 8).

        Making the producer asks a broker which Kafka it runs, so there is no ready without a live
        broker. kafka-python 3.0.13 gives up after 30 seconds (bootstrap_timeout_ms), and 2.3.3
        after 2 (api_version_auto_timeout_ms).
        """
        if self._writer is not None:
            raise DriverError("came twice")
        protocol = field(command, "protocol")
        if protocol != PROTOCOL:
            raise DriverError(f"protocol {protocol}, but this driver speaks {PROTOCOL}")
        self._brokers = field(command, "brokers")
        self._topic = field(command, "topic")
        self._partitions = field(command, "partitions")
        if not self._brokers or not self._topic or self._partitions < 1:
            raise DriverError("needs brokers, a topic and at least one partition")
        settings = producer_settings(field(command, "settings"), field(command, "options"))
        try:
            producer = self._new_producer(
                bootstrap_servers=self._brokers, client_id=CLIENT_ID, **settings)
        except KafkaError as e:
            raise DriverError(f"starting kafka-python's producer: {e}") from e
        self._writer = Writer(producer, self._events, self._topic, self._partitions)
        self._events.write(
            "ready", driver="python", client=f"kafka-python@{kafka.__version__}",
            settings={name: str(producer.config[name]) for name in SHOWN})

    def _subscribe(self):
        """Makes kafka-python's consumer, a client of its own beside the producer, and starts
        reading the topic with it. The reader answers subscribed.

        The consumer is kafka-python's as it ships. With no group_id it joins no group and
        commits nothing. auto_offset_reset stays at latest, its default, though the driver reads
        from the start: the reader seeks there itself. The setting then matters only if the log
        no longer holds the reader's position, as after losing its last records. kafka-python
        moves the position by itself then, and the checker reports what that skips or delivers
        again.
        """
        if self._reader is not None:
            raise DriverError("came twice")
        try:
            consumer = self._new_consumer(bootstrap_servers=self._brokers, client_id=CLIENT_ID)
            self._reader = Reader(consumer, self._events)
            self._reader.start(self._topic, self._partitions)
        except KafkaError as e:
            raise DriverError(f"starting kafka-python's consumer: {e}") from e


def field(command, name):
    """One field of a command, which the command must have."""
    if name not in command:
        raise DriverError(f"needs {name!r}")
    return command[name]


def producer_settings(name, options):
    """kafka-python's producer settings for a named set, as KafkaProducer takes them.

    defaults is kafka-python as it ships. Since 3.0 that means acknowledgements from every in-sync
    copy (acks='all') with idempotence on, and retries until delivery_timeout_ms, two minutes, has
    passed. Its docs promise that with idempotence on, "the producer will ensure that exactly one
    copy of each message is written in the stream", and the checker holds it to that. kafka-python
    2.3.3 still ships with acks=1 and idempotence off, so there defaults is the same as acks-one.

    acks-one asks for the leader's acknowledgement alone, for the settings check (DESIGN.md, Java
    and Python). kafka-python's docs say of it that "should the leader fail immediately after
    acknowledging the record but before the followers have replicated it then the record will be
    lost". Given acks=1 alone, kafka-python turns idempotence off by itself, with no more than a
    warning in its log, so acks-one sets it off here, in the code.

    A scenario's options are refused (rule 6). kafka-python sends request_timeout_ms as the
    produce request's timeout, and also waits that long for each answer, so it can't change
    produce_timeout alone; and it sizes batches in bytes, so it has no max_batch_messages. None of
    the five table faults sets either.
    """
    if options:
        raise DriverError(f"option {min(options)!r}: this driver takes no options")
    if name == "defaults":
        return {}
    if name == "acks-one":
        return {"acks": 1, "enable_idempotence": False}
    raise DriverError(f"no settings named {name!r}: want defaults or acks-one")


class Writer:
    """kafka-python's producer, and what becomes of each value handed to it.

    The driver's main thread calls publish and close. Outcomes arrive on kafka-python's own
    thread, and Events keeps the two threads' lines apart.
    """

    def __init__(self, producer, events, topic, partitions):
        self._producer = producer
        self._events = events
        self._topic = topic
        self._partitions = partitions
        self._closed = False  # close-writer has come

    def publish(self, value, partition):
        """Hands one value to kafka-python's producer, and answers taken once send has returned.

        The value goes as decimal text with no key (rule 4). send returns as soon as the record is
        in the producer's buffer. It waits only for the topic's metadata, before the first record,
        a minute at most (max_block_ms). An error it raises is about this one value.
        """
        if self._closed:
            raise DriverError("came after close-writer")
        if value < 1:
            raise DriverError("values start at 1")
        if not 0 <= partition < self._partitions:
            raise DriverError(
                f"partition {partition}, but the topic's partitions run from 0 to"
                f" {self._partitions - 1}")
        try:
            future = self._producer.send(
                self._topic, value=str(value).encode(), partition=partition)
        except Exception as e:
            self._failed(value, e)
        else:
            future.add_callback(self._stored, value)
            future.add_errback(self._failed, value)
        self._events.write("taken", value=value)

    def _stored(self, value, position):
        """Reports a value the broker acknowledged, with its partition and offset (rule 5).

        There isn't always an offset. A broker that has a batch already, but no longer knows
        where, answers DUPLICATE_SEQUENCE_NUMBER, and kafka-python counts that as a success, with
        an offset of -1.
        """
        if position.offset < 0:
            self._events.write("info", value=value, error="acknowledged, but without an offset")
        else:
            self._events.write(
                "ok", value=value, partition=position.partition, offset=position.offset)

    def _failed(self, value, error):
        """Reports a value that came back with an error.

        It is always an info, never a fail (rule 5). kafka-python's docs don't promise that such
        a record wasn't written. They advise the program "to shut down the producer and check the
        contents of the last produced message to ensure that it is not duplicated".
        """
        code = kafka_code(error)
        given = {} if code is None else {"code": code}
        self._events.write("info", value=value, error=repr(error), **given)

    def close(self):
        """Closes kafka-python's producer, and answers writer-closed.

        close first waits until every value has an outcome, and kafka-python reports a value's
        outcome before it counts the value as done, so writer-closed comes after them all. A
        record that can't be delivered holds it up for two minutes (delivery_timeout_ms). An error
        from close is about no one value, so it becomes an error event from the producer. A value
        it left without an outcome counts as unknown: driftlab check looks for those itself.
        """
        if self._closed:
            raise DriverError("came twice")
        self._closed = True
        try:
            self._producer.close()
        except Exception as e:
            self._events.write("error", process="producer", error=repr(e))
        self._events.write("writer-closed")


def kafka_code(error):
    """Kafka's number for an error kafka-python reported, such as 6 for NOT_LEADER_OR_FOLLOWER, or
    None for an error that has none.

    A 7 has to be the broker's own answer, REQUEST_TIMED_OUT: the runner takes one as evidence
    that the broker gave up waiting for its followers. But kafka-python uses the same class when
    its own request_timeout_ms runs out. It says so in a message, where the broker's answer comes
    with none.
    """
    if not isinstance(error, BrokerResponseError):
        return None
    if isinstance(error, RequestTimedOutError) and any(error.args):
        return None
    return error.errno


class Reader:
    """kafka-python's consumer, with a thread of its own to poll it, and what it receives.

    kafka-python's docs say its consumer "is not thread safe and should not be shared across
    threads", so the threads take turns: the driver's main thread has it until start has started
    the reading thread, and again once that thread has ended.
    """

    # How long one poll waits when there is nothing to read, in milliseconds. poll returns as soon
    # as there is something. kafka-python has no call that ends a poll early, so this is also the
    # longest stop-reader waits for one.
    POLL_MS = 200

    # How long the reader waits after an error before it polls again, in seconds.
    PAUSE = 0.1

    # How long start looks for where a partition begins, in milliseconds.
    START_MS = 60_000

    def __init__(self, consumer, events):
        self._consumer = consumer
        self._events = events
        self._thread = threading.Thread(target=self._read, name="driftlab-reader", daemon=True)
        self._stopping = threading.Event()  # stop-reader has come
        self._died = None  # what ended the reading thread, if stop-reader didn't

    def start(self, topic, partitions):
        """Starts reading every partition from its oldest offset, which in the run's fresh topic
        is 0, and answers subscribed.

        seek_to_beginning only notes where to start, so start asks for every position, and by the
        time it answers, kafka-python knows where each partition begins. The reading thread starts
        only once subscribed is written, so no deliver comes before it.
        """
        everything = [TopicPartition(topic, p) for p in range(partitions)]
        self._consumer.assign(everything)
        self._consumer.seek_to_beginning()
        for tp in everything:
            if self._consumer.position(tp, timeout_ms=self.START_MS) is None:
                raise DriverError(
                    f"no start found for partition {tp.partition} in {self.START_MS // 1000} s")
        self._events.write("subscribed")
        self._thread.start()

    def _read(self):
        """Runs on the reading thread. Whatever ends it early is kept for stop, which must not
        answer as if every delivery had been reported.
        """
        try:
            self._poll()
        except Exception as e:
            self._died = e

    def _poll(self):
        """Polls until stop-reader comes, and reports every record.

        The records one poll returns share its number, counted from 1 over the polls that returned
        any, as drivers/franzgo/faults counts them.

        kafka-python deals with a lost leader or a dropped connection by itself. An error that
        comes out of poll is one it leaves to the program, and it is about no one value, so it
        becomes an error event from the consumer. The reader then polls again, as every driver's
        does, but only after a pause, so an error that comes back at once can't flood the history.
        """
        polls = 0
        while not self._stopping.is_set():
            try:
                received = self._consumer.poll(timeout_ms=self.POLL_MS)
            except Exception as e:
                self._events.write("error", process="consumer", error=repr(e))
                self._stopping.wait(self.PAUSE)
                continue
            if received:
                polls += 1
            for records in received.values():
                for record in records:
                    self._deliver(record, polls)

    def _deliver(self, record, poll):
        """Reports one record: a deliver, with the position it was read from. A record that holds
        no driftlab value, which none in the run's own topic should, is an error event instead.
        """
        text = record.value or b""
        # isdigit first, because int alone would also take b" 7" and b"1_0".
        value = int(text) if text.isdigit() else 0
        if value < 1:  # values start at 1
            self._events.write(
                "error", process="consumer",
                error=f"partition {record.partition} offset {record.offset} holds"
                      f" {record.value!r}, not a driftlab value")
            return
        self._events.write(
            "deliver", value=value, partition=record.partition, offset=record.offset, poll=poll)

    def stop(self):
        """Stops the reader, and answers reader-stopped once every record it received is reported.

        The reading thread looks for stop-reader only between polls, after it has reported
        everything the last one returned. An error from close doesn't stop the driver, since every
        delivery is reported by then: it becomes an error event from the consumer.
        """
        if self._stopping.is_set():
            raise DriverError("came twice")
        self._stopping.set()
        self._thread.join()
        if self._died is not None:
            raise DriverError(f"the reading thread died: {self._died!r}") from self._died
        try:
            self._consumer.close()
        except Exception as e:
            self._events.write("error", process="consumer", error=repr(e))
        self._events.write("reader-stopped")


def main():
    """Runs the driver on the process's stdin and stdout.

    The protocol's lines go to stdout, and sys.stdout is pointed at stderr, so nothing a library
    prints can land among them (rule 2). The driver exits with status 0 once stdin ends (rule 8).
    At a line it can't carry out it exits with status 1, after saying why on stderr. So does an
    error nobody expected, a bug here or in kafka-python, which leaves its whole traceback.

    os._exit ends the process at once. sys.exit would first wait up to a second for a producer
    still open, and can crash if one of kafka-python's threads is writing its log just then.
    """
    stdout = sys.stdout.buffer
    sys.stdout = sys.stderr
    logging.basicConfig(level=logging.INFO)  # to stderr
    status = 0
    try:
        Driver(stdout).serve(sys.stdin.buffer)
    except DriverError as e:
        print(f"driftlab-python: {e}", file=sys.stderr)
        status = 1
    except Exception:
        traceback.print_exc()
        status = 1
    sys.stderr.flush()
    os._exit(status)


if __name__ == "__main__":
    main()
