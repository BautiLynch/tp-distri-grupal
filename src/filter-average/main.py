from datetime import datetime
import os
import logging
import sys

from common import middleware
from common.heartbeat import HeartbeatSender
from common.shutdown import GracefulShutdown
from common.storage.message_publisher import MessagePublisher
from common.storage.eof_counter import EofCounter
from common.storage.state_log import StateLog
from common.message_protocol.internal import deserialize_msg, MsgType
from common.message_protocol.fields import encode_fields, decode_fields
from common.message_protocol.queries import QueryId

ID = os.environ["ID"]
MOM_HOST = os.environ["MOM_HOST"]
MONITOR_IPS = os.environ["MONITOR_IPS"].split(",")
HEARTBEAT_PORT = int(os.environ["HEARTBEAT_PORT"])
HEARTBEAT_INTERVAL = int(os.environ.get("HEARTBEAT_INTERVAL", 5))
INPUT_EXCHANGE = os.environ["INPUT_EXCHANGE"]
OUTPUT_EXCHANGE = os.environ["OUTPUT_EXCHANGE"]

AVERAGE_AMOUNT = int(os.environ["AVERAGE_AMOUNT"])
FILTER_YEAR_AMOUNT = int(os.environ["FILTER_YEAR_AMOUNT"])
STORAGE_PATH = os.environ.get("STORAGE_PATH", "storage")
YEAR = int(os.environ["YEAR"])


class FilterAverage:

    def __init__(self):
        self.heartbeat = HeartbeatSender(
            MONITOR_IPS, HEARTBEAT_PORT, f"filter_average_{ID}", HEARTBEAT_INTERVAL
        )
        self.shutdown = GracefulShutdown()
        self.last_received = {}
        self.state = StateLog(f"{STORAGE_PATH}/filter_average_{ID}_state")
        self.input_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, INPUT_EXCHANGE, [ID], consume=True, queue_name=f"filter_average_{ID}"
        )
        self.output_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, OUTPUT_EXCHANGE, [], consume=False
        )

        self.eofs = EofCounter(
            f"{STORAGE_PATH}/filter_average_{ID}_eofs", FILTER_YEAR_AMOUNT + AVERAGE_AMOUNT
        )
        self.baseline_eofs = EofCounter(
            f"{STORAGE_PATH}/filter_average_{ID}_baseline_eofs", FILTER_YEAR_AMOUNT
        )
        self.results = MessagePublisher(self.output_exchange, f"{STORAGE_PATH}/filter_average_{ID}_publisher", f"filter_average_{ID}")
        self.words_by_client = {}
        self.average_by_client = {}
        self.pending_messages_by_client = {}

    def _add_amount(self, client_id, url, amount):
        words_by_url = self.words_by_client.setdefault(client_id, {})
        words_by_url[url] = words_by_url.get(url, 0) + amount

    def _calculate_average(self, client_id):
        words_by_url = self.words_by_client.get(client_id, {})
        amount_urls = len(words_by_url)
        amount_words = sum(words_by_url.values())
        self.average_by_client[client_id] = amount_words / amount_urls if amount_urls > 0 else 0

    def _process_eof(self, client_id, message_id, message_type, producer_id, disconnected):
        total = self.eofs.save(client_id, producer_id, disconnected)
        disconnected = self.eofs.is_disconnected(client_id)
        if disconnected:
            self.words_by_client.pop(client_id, None)
            self.average_by_client.pop(client_id, None)
            self.pending_messages_by_client.pop(client_id, None)
        if message_type == MsgType.BASELINE_END:
            baseline = self.baseline_eofs.save(client_id, producer_id, disconnected)

        if not disconnected and message_type == MsgType.BASELINE_END and baseline == FILTER_YEAR_AMOUNT:
            self._calculate_average(client_id)

            logging.info(f"Average for client {client_id} calculated: {self.average_by_client[client_id]}")
            logging.info(f"Processing pending messages for client {client_id}: length {len(self.pending_messages_by_client.get(client_id, []))}")
            for url, amount_words in self.pending_messages_by_client.get(client_id, []):
                self._process_abstract(client_id, message_id, url, amount_words)

        if total == FILTER_YEAR_AMOUNT + AVERAGE_AMOUNT:
            self.results.send(MsgType.QUERY_END, client_id, message_id, "end", QueryId.Q5, disconnected)
            self._release_client(client_id)

    def _release_client(self, client_id):
        self.eofs.clear(client_id)
        self.baseline_eofs.clear(client_id)
        self.state.clear(client_id)
        self.words_by_client.pop(client_id, None)
        self.pending_messages_by_client.pop(client_id, None)
        self.average_by_client.pop(client_id, None)
        self.results.clear(client_id)

    def _process_abstract(self, client_id, message_id, url, amount_words):
        if self.average_by_client.get(client_id) is None:
            self.pending_messages_by_client.setdefault(client_id, []).append((url, amount_words))
            return

        if amount_words > self.average_by_client[client_id]:
            self.results.send(MsgType.RESULT, client_id, message_id, "url:" + url, QueryId.Q5, url, amount_words)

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

        is_data = message_type in (MsgType.WORD_YEAR_AMOUNT, MsgType.Q5_CANDIDATE_BATCH)
        if is_data and self.eofs.is_disconnected(client_id):
            self.last_received[producer_id] = (self.state.sequence, message_id)
            ack()
            return

        if is_data:
            average_ready = int(client_id in self.average_by_client)
            record = encode_fields(message, average_ready)
            self.state.save(client_id, record)

            if message_type == MsgType.Q5_CANDIDATE_BATCH:
                _, candidates = fields
                for url, amount in candidates:
                    self._process_abstract(client_id, message_id, url, amount)
            else:
                url, date_modified, amount = fields
                if datetime.fromisoformat(date_modified.replace("Z", "+00:00")).year <= YEAR:
                    self._add_amount(client_id, url, amount)
                else:
                    self._process_abstract(client_id, message_id, url, amount)

        elif message_type in (MsgType.BASELINE_END, MsgType.END_OF_RECORDS):
            logging.debug(
                "%s received %s for client %s from %s (message=%s, disconnected=%s)",
                f"filter_average_{ID}", MsgType(message_type).name, client_id, producer_id,
                message_id.hex(), fields[-1],
            )
            self._process_eof(client_id, message_id, message_type, producer_id, *fields)

        else:
            nack()
            return
        if is_data:
            self.state.mark_processed(client_id)
        self.last_received[producer_id] = (self.state.sequence, message_id)
        ack()

    def _recover_state(self, sequence, record):
        message, average_ready = decode_fields(record)
        message_type, fields = deserialize_msg(message)
        client_id, message_id, producer_id, *fields = fields
        if self.eofs.is_disconnected(client_id):
            return
        if average_ready and client_id not in self.average_by_client:
            self._calculate_average(client_id)
        if message_type == MsgType.Q5_CANDIDATE_BATCH:
            _, candidates = fields
            if not average_ready:
                self.pending_messages_by_client.setdefault(client_id, []).extend(candidates)
        else:
            url, date_modified, amount = fields
            if datetime.fromisoformat(date_modified.replace("Z", "+00:00")).year <= YEAR:
                self._add_amount(client_id, url, amount)
            elif not average_ready:
                self.pending_messages_by_client.setdefault(client_id, []).append((url, amount))
        last = self.last_received.get(producer_id)
        if last is None or sequence > last[0]:
            self.last_received[producer_id] = (sequence, message_id)

    def close(self):
        self.heartbeat.stop()
        for mom in [self.input_exchange, self.output_exchange, self.results, self.eofs, self.baseline_eofs, self.state]:
            try:
                mom.close()
            except Exception as e:
                logging.error(f"Error closing message middleware: {e}")

    def start(self):
        try:
            self.eofs.recover()
            self.baseline_eofs.recover()
            client_id = self.results.recover()
            self.state.recover(self._recover_state)
            if self.results.last is not None and "end" in self.results.last[1]:
                self._release_client(client_id)
            for client_id, count in self.baseline_eofs.counts.items():
                if (count == FILTER_YEAR_AMOUNT and client_id not in self.average_by_client
                        and not self.eofs.is_disconnected(client_id)):
                    self._calculate_average(client_id)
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
    filter_average = FilterAverage()
    filter_average.start()
    return 0


if __name__ == "__main__":
    sys.exit(main())
