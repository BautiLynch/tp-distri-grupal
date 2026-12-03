import heapq
import os
import logging
import sys

from common import middleware, storage
from common.heartbeat import HeartbeatSender
from common.shutdown import GracefulShutdown
from common.storage.message_publisher import MessagePublisher
from common.storage.eof_counter import EofCounter
from common.storage.state_log import StateLog
from common.message_protocol.batches import word_summary
from common.message_protocol.internal import deserialize_msg, MsgType

ID = os.environ["ID"]
MOM_HOST = os.environ["MOM_HOST"]
MONITOR_IPS = os.environ["MONITOR_IPS"].split(",")
HEARTBEAT_PORT = int(os.environ["HEARTBEAT_PORT"])
HEARTBEAT_INTERVAL = int(os.environ.get("HEARTBEAT_INTERVAL", 5))
INPUT_EXCHANGE = os.environ["INPUT_EXCHANGE"]
OUTPUT_QUEUE = os.environ["OUTPUT_QUEUE"]
SPLITTER_AMOUNT = int(os.environ["SPLITTER_AMOUNT"])
TOP_SIZE = int(os.environ["TOP_SIZE"])
STORAGE_PATH = os.environ.get("STORAGE_PATH", "storage")

class AggregationFilter:

    def __init__(self):
        self.heartbeat = HeartbeatSender(
            MONITOR_IPS, HEARTBEAT_PORT, f"aggregation_{ID}", HEARTBEAT_INTERVAL
        )
        self.shutdown = GracefulShutdown()
        self.last_received = {}
        self.state = StateLog(f"{STORAGE_PATH}/aggregation_{ID}_state")
        self.input_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, INPUT_EXCHANGE, [f"words_{ID}"], consume=True, queue_name=f"aggregation_{ID}"
        )
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, OUTPUT_QUEUE
        )
        self.eofs = EofCounter(f"{STORAGE_PATH}/aggregation_{ID}_eofs", SPLITTER_AMOUNT)
        self.words_by_client = {}
        self.results = MessagePublisher(
            self.output_queue, f"{STORAGE_PATH}/aggregation_{ID}_publisher", f"aggregation_{ID}",
            get_routing_key=lambda message_type, client_id, fields: None,
        )

    def _process_eof(self, client_id, message_id, producer_id, disconnected):
        count = self.eofs.save(client_id, producer_id, disconnected)
        disconnected = self.eofs.is_disconnected(client_id)
        if disconnected:
            self.words_by_client.pop(client_id, None)
        if count == SPLITTER_AMOUNT:
            if disconnected:
                self.results.send(MsgType.END_OF_RECORDS, client_id, message_id, "end", True)
            else:
                top_parcial = heapq.nlargest(
                    TOP_SIZE,
                    self.words_by_client.get(client_id, {}).items(),
                    key=lambda item: item[1],
                )
                self.results.send(MsgType.PARTIAL_TOP, client_id, message_id, "end", top_parcial)
            self._release_client(client_id)

    def _release_client(self, client_id):
        self.eofs.clear(client_id)
        self.state.clear(client_id)
        self.words_by_client.pop(client_id, None)
        self.results.clear(client_id)

    def _process_words(self, client_id, words):
        counts = self.words_by_client.setdefault(client_id, {})
        for word, amount, _ in words:
            # Q4 cuenta abstracts que contienen la palabra, no repeticiones.
            counts[word] = counts.get(word, 0) + amount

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

        if message_type == MsgType.WORD_SUMMARY_BATCH and self.eofs.is_disconnected(client_id):
            self.last_received[producer_id] = (self.state.sequence, message_id)
            ack()
            return

        if message_type == MsgType.WORD_SUMMARY_BATCH:
            self.state.save(client_id, message)
            self._process_words(client_id, word_summary(message_type, fields))

        elif message_type == MsgType.END_OF_RECORDS:
            logging.debug(
                "%s received %s for client %s from %s (message=%s, disconnected=%s)",
                f"aggregation_{ID}", MsgType(message_type).name, client_id, producer_id,
                message_id.hex(), fields[-1],
            )
            self._process_eof(client_id, message_id, producer_id, *fields)
        else:
            nack()
            return
        
        if message_type == MsgType.WORD_SUMMARY_BATCH:
            self.state.mark_processed(client_id)
            
        self.last_received[producer_id] = (self.state.sequence, message_id)
        ack()

    def _recover_state(self, sequence, record):
        message_type, fields = deserialize_msg(record)
        client_id, message_id, producer_id, *fields = fields
        if self.eofs.is_disconnected(client_id):
            return
        self._process_words(client_id, word_summary(message_type, fields))
        last = self.last_received.get(producer_id)
        if last is None or sequence > last[0]:
            self.last_received[producer_id] = (sequence, message_id)

    def close(self):
        self.heartbeat.stop()
        for mom in [self.input_exchange, self.output_queue, self.results, self.eofs, self.state]:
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
    aggregation_filter = AggregationFilter()
    aggregation_filter.start()
    return 0


if __name__ == "__main__":
    sys.exit(main())
