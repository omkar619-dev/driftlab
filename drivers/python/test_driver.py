"""Tests for driver.py. They need kafka-python, but no Kafka:

    python -m unittest -v

Producer and Consumer stand in for kafka-python's clients, so a test decides what becomes of each
record. The settings are tested on the real KafkaProducer: told which Kafka to expect
(api_version), it is made without asking a broker.
"""

import gc
import json
import logging
import os
import subprocess
import sys
import threading
import time
import unittest
import warnings
from types import SimpleNamespace

import kafka
from kafka import KafkaProducer, TopicPartition
from kafka.errors import (
    KafkaConnectionError, KafkaError, KafkaTimeoutError, MessageSizeTooLargeError,
    NotLeaderForPartitionError, RequestTimedOutError)
from kafka.future import Future

import driver

# The folder that holds driver.py, so the tests can start it from any other.
HERE = os.path.dirname(os.path.abspath(__file__))

BROKERS = ["127.0.0.1:29092", "127.0.0.1:39092", "127.0.0.1:49092"]

# What each release does when a program sets nothing: the settings ready must show. Up to 2.3 a
# program that wants its messages kept has to ask for it.
DEFAULTS = {
    "3.0.13": {"acks": "-1", "enable_idempotence": "True"},
    "2.3.3": {"acks": "1", "enable_idempotence": "False"},
}[kafka.__version__]

# The same three in every release, with either set of settings.
RETRIES = {
    "max_in_flight_requests_per_connection": "5",
    "retries": "inf",
    "delivery_timeout_ms": "120000",
}


def setup(**changes):
    """The runner's setup command, with these fields changed."""
    return {"cmd": "setup", "protocol": 1, "brokers": BROKERS, "topic": "t", "partitions": 1,
            "settings": "defaults", "options": {}, **changes}


def publish(value, partition=0):
    return {"cmd": "publish", "value": value, "partition": partition}


SUBSCRIBE = {"cmd": "subscribe"}
CLOSE = {"cmd": "close-writer"}
STOP = {"cmd": "stop-reader"}


class Out:
    """The driver's stdout, read back as events. As in a pipe, a line shows only once it has been
    flushed. Write number fail_at, if set, fails.
    """

    def __init__(self, fail_at=None):
        self._fail_at = fail_at
        self._writes = 0
        self._held = self._shown = b""
        self._change = threading.Condition()

    def write(self, line):
        with self._change:
            self._writes += 1
            if self._writes == self._fail_at:
                raise BrokenPipeError("Broken pipe")
            self._held += line

    def flush(self):
        with self._change:
            self._shown += self._held
            self._held = b""
            self._change.notify_all()

    def events(self):
        return [json.loads(line) for line in self._shown.splitlines()]

    def wait_for(self, event, count):
        """Waits until this many of these events are written, or fails after ten seconds."""
        with self._change:
            if not self._change.wait_for(
                    lambda: sum(e["event"] == event for e in self.events()) >= count, timeout=10):
                raise AssertionError(f"no {count} {event} after 10 s: {self.events()}")


class Producer:
    """Stands in for KafkaProducer. It gives each record to outcome, with the record's future.

    outcome settles the future, or returns a function that does, which close then calls: that is
    a record still on its way when close-writer comes.
    """

    def __init__(self, outcome=None, close_error=None):
        self.config = {**DEFAULTS, **RETRIES}
        self.sent = []
        self._outcome = outcome or (lambda value, future: stored(future, len(self.sent) - 1))
        self._close_error = close_error
        self._waiting = []

    def send(self, topic, value, partition):
        self.sent.append((topic, value, partition))
        future = Future()
        later = self._outcome(value, future)
        if later:
            self._waiting.append(later)
        return future

    def close(self):
        for settle in self._waiting:
            settle()
        if self._close_error:
            raise self._close_error


def stored(future, offset, partition=0):
    """Settles a future as kafka-python does for a record the broker acknowledged."""
    future.success(SimpleNamespace(partition=partition, offset=offset))


class Consumer:
    """Stands in for KafkaConsumer. Each poll takes the next of polls, and raises it if it is an
    error. Once they run out, a poll waits and returns nothing, as with a topic read to its end.
    """

    def __init__(self, *polls, start=0, close_error=None):
        self._polls = list(polls)
        self._start = start
        self._close_error = close_error
        self.calls = []
        self.polled = []  # when each poll came
        self.polling = threading.Event()  # the first poll has come

    def assign(self, partitions):
        self.calls.append(("assign", partitions))

    def seek_to_beginning(self):
        self.calls.append(("seek_to_beginning",))

    def position(self, partition, timeout_ms):
        self.calls.append(("position", partition))
        return self._start

    def poll(self, timeout_ms):
        self.polled.append(time.monotonic())
        self.polling.set()
        if not self._polls:
            time.sleep(0.01)
            return {}
        received = self._polls.pop(0)
        if isinstance(received, Exception):
            raise received
        return received

    def close(self):
        self.calls.append(("close",))
        if self._close_error:
            raise self._close_error


def records(partition, first, *values):
    """What one poll returns for one partition: these values, from this offset on."""
    return {TopicPartition("t", partition): [
        SimpleNamespace(partition=partition, offset=first + i, value=value)
        for i, value in enumerate(values)]}


class Case(unittest.TestCase):
    """What every test uses to run the driver."""

    def drive(self, *commands, producer=None, consumer=None, out=None):
        """Runs the driver on these commands, and returns the events it wrote. A command that is a
        function is called instead of sent, between the command before it and the one after.
        """
        out = out or Out()
        self.made = []  # the settings each client was made with

        def client(stand_in):
            def make(**config):
                self.made.append(config)
                return stand_in
            return make

        def lines():
            for command in commands:
                if callable(command):
                    command(out)
                else:
                    yield json.dumps(command).encode() + b"\n"

        driver.Driver(out, client(producer or Producer()), client(consumer or Consumer())).serve(
            lines())
        return out.events()

    def refused(self, want, *commands, **clients):
        """Runs the driver on these commands, checks the error it stops with, and returns the
        events it wrote before.
        """
        out = Out()
        with self.assertRaises(driver.DriverError) as caught:
            self.drive(*commands, out=out, **clients)
        self.assertEqual(want, str(caught.exception))
        return out.events()


class DriverTest(Case):
    def ready(self, settings):
        """The driver's ready with a real KafkaProducer, which no broker ever answers."""
        out = Out()
        made = []

        def new_producer(**config):
            made.append(KafkaProducer(**config, api_version=(4, 3)))
            return made[0]

        with warnings.catch_warnings():
            # kafka-python 3 leaves a refused connection for Python to clean up, and Python warns
            # of it when it does: here, and not in the middle of another test.
            warnings.simplefilter("ignore", ResourceWarning)
            command = setup(brokers=["127.0.0.1:1"], settings=settings)
            driver.Driver(out, new_producer).serve([json.dumps(command).encode()])
            made[0].close()
            gc.collect()
        return out.events()

    def test_ready_shows_the_defaults_in_force(self):
        self.assertEqual([{
            "event": "ready", "driver": "python", "client": f"kafka-python@{kafka.__version__}",
            "settings": {**DEFAULTS, **RETRIES}}], self.ready("defaults"))

    def test_ready_shows_acks_one_in_force(self):
        self.assertEqual([{
            "event": "ready", "driver": "python", "client": f"kafka-python@{kafka.__version__}",
            "settings": {"acks": "1", "enable_idempotence": "False", **RETRIES}}],
            self.ready("acks-one"))

    def test_what_each_client_is_made_with(self):
        # Both are kafka-python as it ships, told where the brokers are and what to be called.
        # Only acks-one changes the producer.
        as_it_ships = {"bootstrap_servers": BROKERS, "client_id": "driftlab-python"}
        self.drive(setup(), SUBSCRIBE, STOP)
        self.assertEqual([as_it_ships, as_it_ships], self.made)
        self.drive(setup(settings="acks-one"), SUBSCRIBE, STOP)
        self.assertEqual(
            [{**as_it_ships, "acks": 1, "enable_idempotence": False}, as_it_ships], self.made)

    def test_refuses_what_it_cannot_carry_out(self):
        for want, written, *commands in [
            ("command 'setup': protocol 2, but this driver speaks 1", 0, setup(protocol=2)),
            ("command 'setup': no settings named 'idempotent': want defaults or acks-one", 0,
             setup(settings="idempotent")),
            ("command 'setup': option 'produce_timeout': this driver takes no options", 0,
             setup(options={"produce_timeout": "2s"})),
            ("command 'setup': needs brokers, a topic and at least one partition", 0,
             setup(brokers=[])),
            ("command 'setup': needs 'topic'", 0, {"cmd": "setup", "protocol": 1, "brokers": []}),
            ("command 'setup': came twice", 1, setup(), setup()),
            ("command 'publish': came before setup", 0, publish(1)),
            ("command 'publish': values start at 1", 1, setup(), publish(0)),
            ("command 'publish': partition 1, but the topic's partitions run from 0 to 0", 1,
             setup(), publish(1, partition=1)),
            ("command 'publish': came after close-writer", 2, setup(), CLOSE, publish(1)),
            ("command 'close-writer': came twice", 2, setup(), CLOSE, CLOSE),
            ("command 'subscribe': came twice", 2, setup(), SUBSCRIBE, SUBSCRIBE),
            ("command 'stop-reader': came before subscribe", 1, setup(), STOP),
            ("command 'stop-reader': came twice", 3, setup(), SUBSCRIBE, STOP, STOP),
            ("command 'flush': no such command", 1, setup(), {"cmd": "flush"}),
            ("command None: no such command", 1, setup(), {}),
            (r"reading b'7\n': not a command", 0, 7),
        ]:
            with self.subTest(want):
                self.assertEqual(written, len(self.refused(want, *commands)))

    def test_setup_and_subscribe_stop_on_kafkas_error(self):
        def new_client(**config):
            raise KafkaTimeoutError("Unable to bootstrap from ['127.0.0.1:29092']")

        why = "KafkaTimeoutError: Unable to bootstrap from ['127.0.0.1:29092']"
        for command, client, clients in [
            (setup(), "producer", [new_client]),
            (SUBSCRIBE, "consumer", [lambda **config: Producer(), new_client]),
        ]:
            with self.subTest(client), self.assertRaises(driver.DriverError) as caught:
                driver.Driver(Out(), *clients).serve(
                    json.dumps(c).encode() for c in (setup(), command))
            self.assertEqual(
                f"command {command['cmd']!r}: starting kafka-python's {client}: {why}",
                str(caught.exception))


class WriterTest(Case):
    def test_reports_each_outcome(self):
        # The error each value ends with, and the code the driver must give for it. The broker's
        # answers come without a message. 7 is also what kafka-python uses for its own timeout.
        errors = [
            (NotLeaderForPartitionError(None), {"code": 6}),
            (MessageSizeTooLargeError(None), {"code": 10}),
            (RequestTimedOutError(None), {"code": 7}),
            (RequestTimedOutError("Request timed out after 30000 ms"), {}),
            (KafkaTimeoutError("Expiring 1 record(s)"), {}),
            (KafkaConnectionError("socket disconnected"), {}),
        ]

        def outcome(value, future):
            if value == b"7":
                stored(future, 41, partition=1)
            else:
                future.failure(errors[int(value) - 1][0])

        producer = Producer(outcome)
        events = self.drive(
            setup(partitions=2), *(publish(v, partition=1) for v in range(1, 8)), CLOSE,
            producer=producer)
        want = []
        for value, (error, code) in enumerate(errors, 1):
            want += [{"event": "info", "value": value, "error": repr(error), **code},
                     {"event": "taken", "value": value}]
        want += [{"event": "ok", "value": 7, "partition": 1, "offset": 41},
                 {"event": "taken", "value": 7}, {"event": "writer-closed"}]
        self.assertEqual(want, events[1:])
        self.assertEqual([("t", b"%d" % v, 1) for v in range(1, 8)], producer.sent)

    def test_an_error_from_send_is_about_its_value(self):
        def outcome(value, future):
            if value == b"1":
                raise KafkaTimeoutError("Failed to update metadata after 60.0 secs.")
            stored(future, 0)

        self.assertEqual([
            {"event": "info", "value": 1,
             "error": "KafkaTimeoutError('Failed to update metadata after 60.0 secs.')"},
            {"event": "taken", "value": 1},
            {"event": "ok", "value": 2, "partition": 0, "offset": 0},
            {"event": "taken", "value": 2},
        ], self.drive(setup(), publish(1), publish(2), producer=Producer(outcome))[1:])

    def test_no_offset_is_no_ok(self):
        producer = Producer(lambda value, future: stored(future, -1))
        self.assertEqual(
            {"event": "info", "value": 1, "error": "acknowledged, but without an offset"},
            self.drive(setup(), publish(1), producer=producer)[1])

    def test_writer_closed_comes_after_every_outcome(self):
        producer = Producer(lambda value, future: lambda: stored(future, int(value) - 1))
        self.assertEqual(
            ["ready", "taken", "taken", "ok", "ok", "writer-closed"],
            [e["event"] for e in self.drive(
                setup(), publish(1), publish(2), CLOSE, producer=producer)])

    def test_an_error_from_close_does_not_stop_the_driver(self):
        # A KeyError, because not every error kafka-python lets out is one of its own.
        self.assertEqual([
            {"event": "error", "process": "producer", "error": "KeyError('t')"},
            {"event": "writer-closed"},
        ], self.drive(setup(), CLOSE, producer=Producer(close_error=KeyError("t")))[1:])

    def test_a_lost_outcome_stops_the_driver(self):
        # The third line is value 1's outcome, written while close runs, where kafka-python only
        # logs the error. writer-closed must not follow it as if nothing were missing.
        out = Out(fail_at=3)
        producer = Producer(lambda value, future: lambda: stored(future, 0))
        logging.disable(logging.CRITICAL)  # kafka-python's log of it
        self.addCleanup(logging.disable, logging.NOTSET)
        with self.assertRaises(driver.DriverError) as caught:
            self.drive(setup(), publish(1), CLOSE, producer=producer, out=out)
        self.assertEqual("command 'close-writer': writing writer-closed: Broken pipe",
                         str(caught.exception))
        self.assertEqual(["ready", "taken"], [e["event"] for e in out.events()])

    def test_lines_never_mix(self):
        halfway, other = threading.Event(), threading.Event()

        class Slow(Out):
            """Stops in the middle of its first line until another line is written, or for 0.2 s."""

            def write(self, line):
                super().write(line[:9])
                if not halfway.is_set():
                    halfway.set()
                    other.wait(0.2)
                super().write(line[9:])

        out = Slow()
        events = driver.Events(out)
        first = threading.Thread(target=events.write, args=("taken",), kwargs={"value": 1})
        first.start()
        self.assertTrue(halfway.wait(10))
        events.write("ok", value=1, partition=0, offset=0)
        other.set()
        first.join()
        self.assertEqual([
            {"event": "taken", "value": 1},
            {"event": "ok", "value": 1, "partition": 0, "offset": 0},
        ], out.events())


class ReaderTest(Case):
    def test_reports_every_record(self):
        consumer = Consumer(
            records(0, 0, b"1", b"3"), {}, {**records(1, 0, b"2"), **records(0, 2, b"5")})
        events = self.drive(
            setup(partitions=2), SUBSCRIBE, lambda out: out.wait_for("deliver", 4), STOP,
            consumer=consumer)
        # The second poll returned nothing, so it has no number.
        self.assertEqual([
            {"event": "subscribed"},
            {"event": "deliver", "value": 1, "partition": 0, "offset": 0, "poll": 1},
            {"event": "deliver", "value": 3, "partition": 0, "offset": 1, "poll": 1},
            {"event": "deliver", "value": 2, "partition": 1, "offset": 0, "poll": 2},
            {"event": "deliver", "value": 5, "partition": 0, "offset": 2, "poll": 2},
            {"event": "reader-stopped"},
        ], events[1:])
        both = [TopicPartition("t", 0), TopicPartition("t", 1)]
        self.assertEqual(
            [("assign", both), ("seek_to_beginning",), ("position", both[0]),
             ("position", both[1]), ("close",)], consumer.calls)

    def test_stops_once_all_it_received_is_reported(self):
        # stop-reader comes while a poll is under way, and that poll then returns three records.
        stopping = threading.Event()

        class Late(Consumer):
            def poll(self, timeout_ms):
                self.polling.set()
                stopping.wait(10)
                time.sleep(0.05)  # by now the driver waits for this thread
                return super().poll(timeout_ms)

        consumer = Late(records(0, 0, b"1", b"2", b"3"))

        def under_way(out):
            consumer.polling.wait(10)
            stopping.set()

        events = self.drive(setup(), SUBSCRIBE, under_way, STOP, consumer=consumer)
        self.assertEqual(
            ["ready", "subscribed", "deliver", "deliver", "deliver", "reader-stopped"],
            [e["event"] for e in events])

    def test_goes_on_after_an_error(self):
        # Again an error of kafka-python's own, and one that isn't.
        consumer = Consumer(
            KafkaConnectionError("socket disconnected"), KeyError("t"), records(0, 0, b"1"))
        events = self.drive(
            setup(), SUBSCRIBE, lambda out: out.wait_for("deliver", 1), STOP, consumer=consumer)
        self.assertEqual([
            {"event": "subscribed"},
            {"event": "error", "process": "consumer",
             "error": "KafkaConnectionError('socket disconnected')"},
            {"event": "error", "process": "consumer", "error": "KeyError('t')"},
            {"event": "deliver", "value": 1, "partition": 0, "offset": 0, "poll": 1},
            {"event": "reader-stopped"},
        ], events[1:])
        first, second = consumer.polled[:2]
        self.assertGreater(second - first, 0.9 * driver.Reader.PAUSE)

    def test_a_record_without_a_driftlab_value_is_an_error(self):
        strange = [b"x", b"", None, b"0", b"-1", b" 7", b"1_0"]
        events = self.drive(
            setup(), SUBSCRIBE, lambda out: out.wait_for("error", len(strange)), STOP,
            consumer=Consumer(records(0, 0, *strange)))
        self.assertEqual([
            {"event": "error", "process": "consumer",
             "error": f"partition 0 offset {i} holds {value!r}, not a driftlab value"}
            for i, value in enumerate(strange)], events[2:-1])

    def test_an_error_from_close_does_not_stop_the_driver(self):
        self.assertEqual([
            {"event": "error", "process": "consumer", "error": "KafkaError('closing')"},
            {"event": "reader-stopped"},
        ], self.drive(setup(), SUBSCRIBE, STOP,
                      consumer=Consumer(close_error=KafkaError("closing")))[2:])

    def test_subscribe_needs_a_start(self):
        events = self.refused(
            "command 'subscribe': no start found for partition 0 in 60 s",
            setup(), SUBSCRIBE, consumer=Consumer(start=None))
        self.assertEqual(["ready"], [e["event"] for e in events])

    def test_a_lost_delivery_stops_the_driver(self):
        # The third line is the deliver. reader-stopped must not follow it.
        consumer = Consumer(records(0, 0, b"1"))
        with self.assertRaises(driver.DriverError) as caught:
            self.drive(setup(), SUBSCRIBE, lambda out: consumer.polling.wait(10), STOP,
                       consumer=consumer, out=Out(fail_at=3))
        self.assertEqual("command 'stop-reader': the reading thread died:"
                         " DriverError('writing deliver: Broken pipe')", str(caught.exception))


class MainTest(unittest.TestCase):
    """The driver as a process, as the runner starts it."""

    def run_driver(self, stdin, *python):
        return subprocess.run([sys.executable, *(python or ["driver.py"])], cwd=HERE,
                              input=stdin, capture_output=True, timeout=30)

    def test_exits_with_0_when_stdin_ends(self):
        done = self.run_driver(b"")
        self.assertEqual((0, b"", b""), (done.returncode, done.stdout, done.stderr))

    def test_says_why_it_stops(self):
        done = self.run_driver(b"nope\n")
        self.assertEqual((1, b""), (done.returncode, done.stdout))
        self.assertEqual(
            r"driftlab-python: reading b'nope\n': Expecting value: line 1 column 1 (char 0)",
            done.stderr.decode().strip())

    def test_stdout_is_for_the_protocol_alone(self):
        # A library that prints, and a driver that then runs into an error nobody expected.
        done = self.run_driver(b'{"cmd":"setup"}\n', "-c", """
import driver
def new_driver(out):
    print("a library's own line")
    raise KeyError("unexpected")
driver.Driver = new_driver
driver.main()
""")
        self.assertEqual((1, b""), (done.returncode, done.stdout))
        self.assertIn(b"a library's own line", done.stderr)
        self.assertIn(b"KeyError: 'unexpected'", done.stderr)


if __name__ == "__main__":
    unittest.main()
