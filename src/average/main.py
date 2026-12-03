import os
import logging
import sys

from common import middleware, storage, hashing
from common.heartbeat import HeartbeatSender
from common.shutdown import GracefulShutdown
from common.storage.message_publisher import MessagePublisher
from common.storage.eof_counter import EofCounter
from common.storage.state_log import StateLog
from common.message_protocol.internal import deserialize_msg, MsgType

ID = os.environ["ID"]
MOM_HOST = os.environ["MOM_HOST"]
MONITOR_IPS = os.environ["MONITOR_IPS"].split(",")
HEARTBEAT_PORT = int(os.environ["HEARTBEAT_PORT"])
HEARTBEAT_INTERVAL = int(os.environ.get("HEARTBEAT_INTERVAL", 5))
AVERAGE_PREFIX = os.environ["AVERAGE_PREFIX"]
INPUT_EXCHANGE = os.environ["INPUT_EXCHANGE"]
OUTPUT_EXCHANGE = os.environ["OUTPUT_EXCHANGE"]
FILTER_AVERAGE_AMOUNT = int(os.environ["FILTER_AVERAGE_AMOUNT"])
FILTER_YEAR_AMOUNT = int(os.environ["FILTER_YEAR_AMOUNT"])

STORAGE_PATH = os.environ.get("STORAGE_PATH", "storage")


class Average:

    def __init__(self):
        self.heartbeat = HeartbeatSender(
            MONITOR_IPS, HEARTBEAT_PORT, f"average_{ID}", HEARTBEAT_INTERVAL
        )
        self.shutdown = GracefulShutdown()
        self.last_received = {}
        self.state = StateLog(f"{STORAGE_PATH}/average_{ID}_state")
        self.input_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, INPUT_EXCHANGE, [ID], consume=True, queue_name=f"average_{ID}"
        )
        self.output_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, OUTPUT_EXCHANGE, [f"{index}" for index in range(FILTER_AVERAGE_AMOUNT)], consume=False
        )

        self.urls_by_client = {}
        self.eofs = EofCounter(f"{STORAGE_PATH}/average_{ID}_eofs", FILTER_YEAR_AMOUNT)
        self.results = MessagePublisher(
            self.output_exchange, f"{STORAGE_PATH}/average_{ID}_publisher", f"average_{ID}",
            get_routing_key=self._routing_key,
        )

    def _routing_key(self, message_type, client_id, fields):
        if message_type == MsgType.Q5_CANDIDATE_BATCH:
            destination, _ = fields
            return destination
        return None

    def _process_eof(self, client_id, message_id, producer_id, disconnected):
        count = self.eofs.save(client_id, producer_id, disconnected)
        disconnected = self.eofs.is_disconnected(client_id)
        if disconnected:
            self.urls_by_client.pop(client_id, None)
        if count != FILTER_YEAR_AMOUNT:
            return

        batches = {}
        for url, amount in self.urls_by_client.get(client_id, {}).items():
            destination = hashing.get_hash_key(f"{client_id}_{url}", FILTER_AVERAGE_AMOUNT)
            batches.setdefault(destination, []).append((url, amount))

        for destination, candidates in batches.items():
            self.results.send_batches(
                MsgType.Q5_CANDIDATE_BATCH, client_id, message_id,
                f"candidates:{destination}", candidates, destination,
            )

        self.results.send(MsgType.END_OF_RECORDS, client_id, message_id, "end", disconnected)
        self._release_client(client_id)

    def _release_client(self, client_id):
        self.eofs.clear(client_id)
        self.state.clear(client_id)
        self.urls_by_client.pop(client_id, None)
        self.results.clear(client_id)

    def _add_amount(self, client_id, url, amount):
        urls = self.urls_by_client.setdefault(client_id, {})
        urls[url] = urls.get(url, 0) + amount

    def _apply_amounts(self, client_id, fields):
        rows = fields[-1]
        for url, _, amount in rows:
            self._add_amount(client_id, url, amount)

    def process_message(self, message, ack, nack):
        message_type, fields = deserialize_msg(message)
        client_id, message_id, producer_id, *fields = fields
        last = self.last_received.get(producer_id)
        if ((last is not None and last[1] == message_id)
                or (self.results.last is not None
                    and self.results.last[0] == message_id
                    and "end" in self.results.last[1])):
            ack()
            return

        if message_type == MsgType.URL_AMOUNT_BATCH and self.eofs.is_disconnected(client_id):
            self.last_received[producer_id] = (self.state.sequence, message_id)
            ack()
            return

        if message_type == MsgType.URL_AMOUNT_BATCH:
            self.state.save(client_id, message)
            self._apply_amounts(client_id, fields)

        elif message_type == MsgType.END_OF_RECORDS:
            logging.debug(
                "%s received %s for client %s from %s (message=%s, disconnected=%s)",
                f"average_{ID}", MsgType(message_type).name, client_id, producer_id,
                message_id.hex(), fields[-1],
            )
            self._process_eof(client_id, message_id, producer_id, *fields)
        else:
            nack()
            return
        if message_type == MsgType.URL_AMOUNT_BATCH:
            self.state.mark_processed(client_id)
        self.last_received[producer_id] = (self.state.sequence, message_id)
        ack()

    def _recover_state(self, sequence, record):
        _, fields = deserialize_msg(record)
        client_id, message_id, producer_id, *fields = fields
        if self.eofs.is_disconnected(client_id):
            return
        self._apply_amounts(client_id, fields)
        last = self.last_received.get(producer_id)
        if last is None or sequence > last[0]:
            self.last_received[producer_id] = (sequence, message_id)

    def close(self):
        self.heartbeat.stop()
        for mom in [self.input_exchange, self.output_exchange, self.results, self.eofs, self.state]:
            try:
                mom.close()
            except Exception as e:
                logging.error(f"Error closing message middleware: {e}")

    def start(self):
        try:
            self.eofs.recover()
            client_id = self.results.recover()
            self.state.recover(self._recover_state)
            if self.results.last is not None and "end" in self.results.last[1]:
                self._release_client(client_id)
            self.heartbeat.start()
        except Exception:
            self.close()
            raise
        self.shutdown.run(self.input_exchange, self.process_message, self.close)

def main():
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s.%(msecs)03d | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    average = Average()
    average.start()
    return 0


if __name__ == "__main__":
    sys.exit(main())
