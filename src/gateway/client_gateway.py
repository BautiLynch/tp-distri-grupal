import logging
import os
import socket
from uuid import uuid4

from common import middleware, message_protocol
from common.message_protocol.external import MsgType, send_msg, recv_msg
from common.socket_options import configure_keepalive
from common.storage.wal import WriteAheadLog
from common.message_protocol.fields import encode_fields
from common.message_protocol.batches import batches
from helpers import preprocess_article, parse_article

MOM_HOST = os.environ["MOM_HOST"]
FILTER_PREFIX = os.environ["FILTER_PREFIX"]
FILTER_AMOUNT = int(os.environ["FILTER_AMOUNT"])
SPLITTER_PREFIX = os.environ["SPLITTER_PREFIX"]
SPLITTER_AMOUNT = int(os.environ["SPLITTER_AMOUNT"])
HANDLER_HOST = os.environ["HANDLER_HOST"]
HANDLER_PORT = int(os.environ["HANDLER_PORT"])
STORAGE_PATH = os.environ.get("STORAGE_PATH", "storage")


def publish_eof(message, filter_exchange, splitter_exchange):
    details = None
    if logging.getLogger().isEnabledFor(logging.DEBUG):
        _, details = message_protocol.internal.deserialize_msg(message)
        logging.debug(
            "Client %s EOF received (message=%s, disconnected=%s)",
            details[0], details[1].hex(), details[-1],
        )

    filter_exchange.send(message)
    if details is not None:
        logging.debug("Client %s EOF published to filters (message=%s)", details[0], details[1].hex())
    splitter_exchange.send(message)
    if details is not None:
        logging.debug(
            "Client %s EOF published to filters and splitters (message=%s, disconnected=%s)",
            details[0], details[1].hex(), details[-1],
        )

class ClientGateway:
    def __init__(self, client_socket, client_id, sigterm_received, wal_lock):
        self.client_socket = client_socket
        self.client_id = client_id
        self.sigterm_received = sigterm_received
        self.filter_exchange = None
        self.article_index = 0
        self.filter_batch_index = 0
        self.splitter_batch_index = 0
        self.splitter_exchange = None
        self.disconnected = False
        self.wal_lock = wal_lock
        self.wal = None

    def run(self):
        if self.sigterm_received.value:
            return
        self.wal = WriteAheadLog(f"{STORAGE_PATH}/gateway_client.wal")
        configure_keepalive(self.client_socket)
        self.filter_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, FILTER_PREFIX, [str(index) for index in range(FILTER_AMOUNT)], consume=False
        )
        self.splitter_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, SPLITTER_PREFIX, [str(index) for index in range(SPLITTER_AMOUNT)], consume=False
        )
        self.send_client_info()
        while not self.sigterm_received.value:
            message_type, fields = self.receive_message()
            if message_type == MsgType.ARTICLE_BATCH:
                rows, = fields
                self.process_batch(rows)
            elif message_type == MsgType.END_OF_RECORDS:
                self.send_eof(False)
                send_msg(self.client_socket, MsgType.ACK)
                logging.debug("Client %s upload acknowledged after %s articles", self.client_id, self.article_index)
                return
            else:
                raise ValueError("Expected an article or end of records")

    def send_client_info(self):
        try:
            send_msg(
                self.client_socket, MsgType.CLIENT_ID, self.client_id
            )
            send_msg(
                self.client_socket, MsgType.HANDLER_ADDRESS,
                HANDLER_HOST, HANDLER_PORT,
            )
        except OSError:
            self.disconnected = True
            raise

    def receive_message(self):
        try:
            return recv_msg(self.client_socket)
        except (OSError, EOFError):
            self.disconnected = True
            raise

    def process_batch(self, articles):
        filtered, split = [], []
        for article in articles:
            filter_row, split_row = preprocess_article(parse_article(article))
            filtered.append(filter_row)
            if split_row is not None:
                split.append(split_row)
        self.article_index += len(articles)
        self.filter_batch_index = self._send_batches(
            self.filter_exchange, message_protocol.internal.MsgType.FILTER_ARTICLE_BATCH,
            filtered, self.filter_batch_index, FILTER_AMOUNT,
        )
        self.splitter_batch_index = self._send_batches(
            self.splitter_exchange, message_protocol.internal.MsgType.SPLITTER_ARTICLE_BATCH,
            split, self.splitter_batch_index, SPLITTER_AMOUNT,
        )

    def _send_batches(self, exchange, kind, rows, index, replicas):
        for part in batches(rows):
            message_id = encode_fields(self.client_id, kind, index)
            message = message_protocol.internal.serialize_msg(kind, self.client_id, message_id, "gateway", part)
            # No usamos queue para no tener que coordinar el EOF
            exchange.send_to(message, str(index % replicas))
            index += 1
        return index

    def send_eof(self, disconnected):
        message_id = uuid4().bytes
        message = message_protocol.internal.serialize_msg(
            message_protocol.internal.MsgType.END_OF_RECORDS,
            self.client_id, message_id, "gateway", disconnected,
        )
        publish_eof(message, self.filter_exchange, self.splitter_exchange)
        with self.wal_lock:
            self.wal.save(encode_fields(self.client_id, True))
            self.wal.mark_processed()
        logging.debug("Client %s recorded as finished in gateway WAL", self.client_id)

    def close(self):
        for resource in (self.filter_exchange, self.splitter_exchange, self.wal):
            if resource is not None:
                try:
                    resource.close()
                except Exception:
                    logging.exception("Could not close a gateway client resource")
        try:
            self.client_socket.shutdown(socket.SHUT_RDWR)
        except OSError as error:
            logging.debug("Client already disconnected: %s", error)
        self.client_socket.close()
        logging.debug("Client %s gateway resources closed after %s articles", self.client_id, self.article_index)
