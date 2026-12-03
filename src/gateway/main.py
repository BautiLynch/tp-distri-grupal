import logging
import multiprocessing
import os
import signal
import socket
import sys
import threading
from pathlib import Path
from uuid import uuid4

from common.heartbeat import HeartbeatSender
from common import middleware, message_protocol
from common.storage.wal import WriteAheadLog
from common.message_protocol.fields import decode_fields, encode_fields
from client_gateway import ClientGateway, publish_eof

SERVER_HOST = os.environ["SERVER_HOST"]
SERVER_PORT = int(os.environ["SERVER_PORT"])
MONITOR_IPS = os.environ["MONITOR_IPS"].split(",")
HEARTBEAT_PORT = int(os.environ["HEARTBEAT_PORT"])
HEARTBEAT_INTERVAL = int(os.environ.get("HEARTBEAT_INTERVAL", 5))
MOM_HOST = os.environ["MOM_HOST"]
FILTER_PREFIX = os.environ["FILTER_PREFIX"]
FILTER_AMOUNT = int(os.environ["FILTER_AMOUNT"])
SPLITTER_PREFIX = os.environ["SPLITTER_PREFIX"]
SPLITTER_AMOUNT = int(os.environ["SPLITTER_AMOUNT"])
STORAGE_PATH = os.environ.get("STORAGE_PATH", "storage")

if FILTER_AMOUNT < 1:
    raise ValueError("FILTER_AMOUNT must be greater than zero")
if SPLITTER_AMOUNT < 1:
    raise ValueError("SPLITTER_AMOUNT must be greater than zero")


_worker_wal_lock = None


def initialize_worker(wal_lock):
    global _worker_wal_lock
    _worker_wal_lock = wal_lock
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s.%(msecs)03d | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        force=True,
    )
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    signal.signal(signal.SIGINT, signal.SIG_IGN)


class Gateway:
    def __init__(self):
        self.heartbeat = HeartbeatSender(
            MONITOR_IPS, HEARTBEAT_PORT, "gateway", HEARTBEAT_INTERVAL
        )
        self.shutdown_requested = threading.Event()
        signal.signal(signal.SIGTERM, self.handle_sigterm)
        signal.signal(signal.SIGINT, self.handle_sigterm)
        self.wal_lock = multiprocessing.RLock()
        self.wal = WriteAheadLog(Path(STORAGE_PATH) / "gateway_client.wal")
        self.next_client_id = 1
        try:
            self.recover()
        except Exception:
            self.wal.close()
            raise

    def recover(self):
        pending_clients = set()
        with self.wal_lock:
            self.wal.file.seek(0)
            record = self.wal.read()
            while record is not None:
                _, payload = record
                client_id, finished = decode_fields(payload)
                if type(client_id) is not int or client_id < 1 or not isinstance(finished, bool):
                    raise ValueError("Invalid gateway client WAL record")
                self.next_client_id = max(self.next_client_id, client_id + 1)
                if finished:
                    pending_clients.discard(client_id)
                else:
                    pending_clients.add(client_id)
                record = self.wal.read()

        logging.debug(
            "Gateway recovery found %s pending clients; next client ID is %s",
            len(pending_clients), self.next_client_id,
        )
        if not pending_clients:
            self._compact_wal()
            return

        filter_exchange = None
        splitter_exchange = None
        try:
            filter_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
                MOM_HOST, FILTER_PREFIX, [str(index) for index in range(FILTER_AMOUNT)], consume=False
            )
            splitter_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
                MOM_HOST, SPLITTER_PREFIX, [str(index) for index in range(SPLITTER_AMOUNT)], consume=False
            )
            for client_id in pending_clients:
                if self.shutdown_requested.is_set():
                    return

                message_id = uuid4().bytes
                message = message_protocol.internal.serialize_msg(
                    message_protocol.internal.MsgType.END_OF_RECORDS,
                    client_id, message_id, "gateway", True,
                )
                publish_eof(message, filter_exchange, splitter_exchange)
                with self.wal_lock:
                    self.wal.save(encode_fields(client_id, True))
                    self.wal.mark_processed()
                logging.info("Recovered pending EOF for client %s", client_id)
        finally:
            for exchange in (filter_exchange, splitter_exchange):
                if exchange is not None:
                    try:
                        exchange.close()
                    except Exception:
                        logging.exception("Could not close a gateway recovery connection")
        self._compact_wal()

    def _compact_wal(self):
        with self.wal_lock:
            path = self.wal.path
            temporary_path = path.with_suffix(".tmp")
            temporary = WriteAheadLog(temporary_path)
            try:
                temporary.discard()
                if self.next_client_id > 1:
                    temporary.save(encode_fields(self.next_client_id - 1, True))
            finally:
                temporary.close()
            self.wal.close()
            try:
                os.replace(temporary_path, path)
                if os.name != "nt":
                    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
                    try:
                        os.fsync(directory)
                    finally:
                        os.close(directory)
            finally:
                self.wal = WriteAheadLog(path)
        logging.debug("Gateway WAL compacted; last assigned client ID is %s", self.next_client_id - 1)

    def handle_sigterm(self, signum, frame):
        self.shutdown_requested.set()

    @staticmethod
    def stop_clients(client_dict, sigterm_received):
        sigterm_received.value = 1
        for connection in list(client_dict.values()):
            try:
                connection.shutdown(socket.SHUT_RDWR)
            except socket.error as error:
                logging.debug("Client already disconnected during shutdown: %s", error)

    @staticmethod
    def handle_client_request(client_socket, client_id, client_dict, sigterm_received):
        client = ClientGateway(client_socket, client_id, sigterm_received, _worker_wal_lock)
        try:
            client.run()
        except (OSError, EOFError) as error:
            if not sigterm_received.value:
                if client.disconnected:
                    logging.info("Client %s disconnected: %s", client_id, error)
                    try:
                        client.send_eof(True)
                    except Exception:
                        logging.exception("Could not send disconnected EOF for client %s", client_id)
                else:
                    logging.error("Gateway failed for client %s: %s", client_id, error)
        except Exception:
            logging.exception("Could not process client %s", client_id)
        finally:
            try:
                client.close()
            finally:
                client_dict.pop(client_id, None)

    def receive_client(self):
        with multiprocessing.Manager() as manager:
            client_dict = manager.dict()
            sigterm_received = manager.Value("c_short", 0)
            with multiprocessing.Pool(
                processes=os.process_cpu_count(), initializer=initialize_worker,
                initargs=(self.wal_lock,),
            ) as processes_pool:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
                    server_socket.bind((SERVER_HOST, SERVER_PORT))
                    server_socket.listen()
                    server_socket.settimeout(0.5)
                    try:
                        if not self.shutdown_requested.is_set():
                            self.heartbeat.start()
                        while not self.shutdown_requested.is_set():
                            try:
                                client_socket, _ = server_socket.accept()

                                logging.info("A new client has connected")
                                client_id = self.next_client_id
                                self.next_client_id += 1
                                logging.debug("Assigned client ID %s; next available ID is %s", client_id, self.next_client_id)
                                with self.wal_lock:
                                    self.wal.save(encode_fields(client_id, False))
                                    self.wal.mark_processed()
                                client_dict[client_id] = client_socket
                                processes_pool.apply_async(
                                    Gateway.handle_client_request,
                                    (client_socket, client_id, client_dict, sigterm_received),
                                    callback=lambda _, connection=client_socket: connection.close(),
                                    error_callback=lambda error, connection=client_socket: (
                                        connection.close(),
                                        logging.error("Gateway worker failed: %s", error),
                                    ),
                                )
                            except socket.timeout:
                                continue
                            except socket.error:
                                if not self.shutdown_requested.is_set():
                                    logging.exception("The connection with the client was lost")
                                    return 1
                                else:
                                    return 0
                            except Exception:
                                logging.exception("Error accepting a client")
                                return 2
                    finally:
                        self.stop_clients(client_dict, sigterm_received)
                        processes_pool.close()
                        processes_pool.join()
        return 0

    def close(self):
        self.wal.close()
        self.shutdown_requested.set()
        self.heartbeat.stop()

    def start(self):
        try:
            return self.receive_client()
        finally:
            self.close()

def main():
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s.%(msecs)03d | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    gateway = Gateway()
    return gateway.start()


if __name__ == "__main__":
    sys.exit(main())
