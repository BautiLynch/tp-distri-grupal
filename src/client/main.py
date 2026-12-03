import logging
import math
import os
import queue
import signal
import socket
import threading
import time
import sys

from common.message_protocol import external
from common.socket_options import configure_keepalive
from common.message_protocol.batches import batches
from results import ResultWriter


LOG_EVERY = 50000
RETRY_DELAY = 5


def socket_call(operation, *args):
    try:
        return operation(*args)
    except (OSError, EOFError) as error:
        raise ConnectionError(str(error)) from error


def expect_message(connection, expected_type):
    message_type, fields = socket_call(external.recv_msg, connection)
    if message_type != expected_type:
        raise ValueError(f"Expected message {expected_type}, got {message_type}")
    return fields


class Client:
    def __init__(self, gateway_host, gateway_port, input_path, output_dir,
                 connection_timeout=10):
        if not gateway_host or not 1 <= gateway_port <= 65535:
            raise ValueError("Invalid gateway address")
        if not math.isfinite(connection_timeout) or connection_timeout <= 0:
            raise ValueError("CONNECTION_TIMEOUT must be positive and finite")
        self.gateway_address = (gateway_host, gateway_port)
        self.input_path = input_path
        self.output_dir = output_dir
        self.connection_timeout = connection_timeout
        self.stopping = threading.Event()
        self.interrupted = threading.Event()
        self.receiver_ready = threading.Event()
        self.receiver_errors = queue.SimpleQueue()
        self.connections = []
        self.connections_lock = threading.RLock()

    def stop(self, interrupted=False):
        # interrupted=True solo desde el handler de señales: distingue una
        # interrupción externa de un stop() interno por un error.
        if interrupted:
            self.interrupted.set()
        self.stopping.set()
        with self.connections_lock:
            if self.connections:
                logging.debug("Closing %s client connections", len(self.connections))
            for connection in self.connections:
                try:
                    connection.shutdown(socket.SHUT_RDWR)
                except OSError as error:
                    logging.debug("Socket already disconnected: %s", error)
                try:
                    connection.close()
                except OSError as error:
                    logging.debug("Could not close client socket: %s", error)
            self.connections.clear()

    def _check_stopping(self):
        self._raise_receiver_error()
        if self.interrupted.is_set() or self.stopping.is_set():
            raise InterruptedError("Client stopped")

    def _connect(self, address, attempts=1):
        for attempt in range(1, attempts + 1):
            self._check_stopping()
            try:
                connection = socket.create_connection(address, self.connection_timeout)
                logging.info("Connected to %s:%s", *address)
                break
            except OSError as error:
                self._check_stopping()
                if attempt == attempts:
                    raise ConnectionError(f"Could not connect to {address}") from error
                delay = 2 ** (attempt - 1)
                logging.warning(
                    "Connection to %s:%s failed (attempt %s/%s): %s; retrying in %ss",
                    *address, attempt, attempts, error, delay,
                )
                self.stopping.wait(delay)
        with self.connections_lock:
            self.connections.append(connection)
            if self.interrupted.is_set() or self.stopping.is_set():
                connection.close()
                raise InterruptedError("Client stopped")
            configure_keepalive(connection)
        return connection

    def _raise_receiver_error(self):
        try:
            error = self.receiver_errors.get_nowait()
        except queue.Empty:
            return
        if isinstance(error, ConnectionError):
            raise error
        raise RuntimeError("Could not receive or save results") from error

    def _receive_results(self, connection, client_id, output):
        try:
            socket_call(external.send_msg, connection, external.MsgType.CLIENT_ID, client_id)
            expect_message(connection, external.MsgType.ACK)
            logging.debug("Client %s registered with the handler", client_id)
            connection.settimeout(None)
            self.receiver_ready.set()
            received_count = 0
            while True:
                message_type, fields = socket_call(external.recv_msg, connection)
                if message_type == external.MsgType.END_OF_RECORDS:
                    disconnected, = fields
                    logging.debug("Client %s received final EOF (disconnected=%s)", client_id, disconnected)
                    if disconnected:
                        raise ConnectionError("Handler cancelled the request")
                    return
                if message_type == external.MsgType.RESULT_BATCH:
                    query_id, rows = fields
                elif message_type == external.MsgType.RESULT:
                    query_id, *row = fields
                    rows = [row]
                else:
                    raise ValueError(f"Unexpected handler message {message_type}")
                for row in rows:
                    output.write(query_id, row)
                received_count += len(rows)
                if received_count % LOG_EVERY == 0:
                    logging.debug(
                        "Client %s received %s results", client_id, received_count,
                    )
        except Exception as error:
            if not self.stopping.is_set():
                self.receiver_errors.put(error)
                self.stop()
        finally:
            self.receiver_ready.set()

    def _send_records(self, connection, source):
        for rows in batches(source):
            self._check_stopping()
            socket_call(external.send_msg, connection, external.MsgType.ARTICLE_BATCH, rows)
        self._check_stopping()
        socket_call(external.send_msg, connection, external.MsgType.END_OF_RECORDS, False)
        connection.settimeout(self.connection_timeout)
        expect_message(connection, external.MsgType.ACK)
        logging.info("Gateway accepted all records")

    def _join_receiver(self, receiver):
        while receiver.is_alive():
            receiver.join(timeout=0.5)
            if self.stopping.is_set():
                return

    def run(self):
        attempt = 0
        while True:
            if self.interrupted.is_set():
                raise InterruptedError("Client interrupted")
            self.stopping.clear()
            self.receiver_ready.clear()
            self.receiver_errors = queue.SimpleQueue()
            attempt += 1
            logging.debug("Starting request attempt %s from the beginning of %s", attempt, self.input_path)
            try:
                self._run_attempt()
                return
            except ConnectionError as error:
                if self.interrupted.is_set():
                    raise InterruptedError("Client interrupted") from error
                logging.warning(
                    "Request attempt %s lost its connection: %s; restarting from scratch in %ss",
                    attempt, error, RETRY_DELAY,
                )
                if self.interrupted.wait(RETRY_DELAY):
                    raise InterruptedError("Client interrupted") from error

    def _run_attempt(self):
        receiver = None
        client_id = None
        with open(self.input_path, "rb") as source:
            with ResultWriter(self.output_dir) as output:
                logging.debug("Reset result files in %s for the new attempt", self.output_dir)
                try:
                    gateway = self._connect(self.gateway_address, attempts=3)
                    client_id, = expect_message(gateway, external.MsgType.CLIENT_ID)
                    logging.debug("Gateway assigned client ID %s", client_id)
                    handler_address = expect_message(gateway, external.MsgType.HANDLER_ADDRESS)
                    gateway.settimeout(None)
                    handler = self._connect(handler_address)
                    receiver = threading.Thread(
                        target=self._receive_results,
                        args=(handler, client_id, output),
                        name="result-receiver",
                    )
                    receiver.start()
                    if not self.receiver_ready.wait(timeout=self.connection_timeout):
                        raise ConnectionError("Timed out waiting for the result receiver")
                    self._check_stopping()
                    self._send_records(gateway, source)
                    self._join_receiver(receiver)
                    self._check_stopping()
                    logging.info("Client %s completed; results saved to %s",
                                 client_id, self.output_dir)
                except Exception:
                    self._raise_receiver_error()
                    raise
                finally:
                    self.stop()
                    if receiver is not None and receiver.ident is not None:
                        receiver.join()
                    logging.debug("Client %s attempt cleanup finished; result receiver stopped", client_id)


def main():
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s.%(msecs)03d | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    started_at = time.perf_counter()
    logging.info("Client started")
    completed = False
    interrupted = False
    previous_handlers = {}
    client = None
    try:
        client = Client(
            os.environ["GATEWAY_HOST"], int(os.environ["GATEWAY_PORT"]),
            os.environ["INPUT_PATH"], os.environ["OUTPUT_DIR"],
            float(os.environ.get("CONNECTION_TIMEOUT", "10")),
        )
        for sig in (signal.SIGTERM, signal.SIGINT):
            previous_handlers[sig] = signal.signal(sig, lambda signum, frame: client.stop(interrupted=True))
        client.run()
        completed = True
    except Exception:
        if client is not None and client.interrupted.is_set():
            interrupted = True
            logging.info("Client interrupted by signal; exiting cleanly")
        else:
            logging.exception("Client failed")
            return 1
    finally:
        for sig, previous in previous_handlers.items():
            signal.signal(sig, previous)
        elapsed = time.perf_counter() - started_at
        logging.info("Client finished; status=%s",
                     "success" if completed or interrupted else "failed")
        logging.info("Client total duration: %.3f seconds", elapsed)
    return 0


if __name__ == "__main__":
    sys.exit(main())
