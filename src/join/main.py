import os
import logging
import sys

from common import middleware
from common.heartbeat import HeartbeatSender
from common.shutdown import GracefulShutdown
from common.storage.message_publisher import MessagePublisher
from common.storage.eof_counter import EofCounter
from common.storage.state_log import StateLog
from common.key_item import KeyItem
from common.message_protocol.internal import deserialize_msg, MsgType
from common.message_protocol.queries import QueryId

MOM_HOST = os.environ["MOM_HOST"]
MONITOR_IPS = os.environ["MONITOR_IPS"].split(",")
HEARTBEAT_PORT = int(os.environ["HEARTBEAT_PORT"])
HEARTBEAT_INTERVAL = int(os.environ.get("HEARTBEAT_INTERVAL", 5))
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
OUTPUT_EXCHANGE = os.environ["OUTPUT_EXCHANGE"]
AGGREGATION_AMOUNT = int(os.environ["AGGREGATION_AMOUNT"])
TOP_SIZE = int(os.environ["TOP_SIZE"])
STORAGE_PATH = os.environ.get("STORAGE_PATH", "storage")

class JoinFilter:

    def __init__(self):
        self.heartbeat = HeartbeatSender(
            MONITOR_IPS, HEARTBEAT_PORT, "join", HEARTBEAT_INTERVAL
        )
        self.shutdown = GracefulShutdown()
        self.last_received = {}
        self.state = StateLog(f"{STORAGE_PATH}/join_state")
        self.input_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, INPUT_QUEUE
        )
        self.output_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, OUTPUT_EXCHANGE, [], consume=False
        )

        self.eofs = EofCounter(f"{STORAGE_PATH}/join_eofs", AGGREGATION_AMOUNT)
        self.results = MessagePublisher(self.output_exchange, f"{STORAGE_PATH}/join_publisher", "join")
        self.top_by_client = {} # Lista de palabras

    def _process_data(self, client_id, top_parcial):
        new_words = []
        for word, amount in top_parcial:
            new_words.append(KeyItem(word, int(amount)))

        top_client = self.top_by_client.get(client_id, [])
        top_client.extend(new_words)
        top_client.sort(key=lambda item: item.amount, reverse=True)

        self.top_by_client[client_id] = top_client[:TOP_SIZE]

    def _all_tops_recieved(self, client_id, message_id, producer_id, disconnected=False):
        count = self.eofs.save(client_id, producer_id, disconnected)
        disconnected = self.eofs.is_disconnected(client_id)
        if disconnected:
            self.top_by_client.pop(client_id, None)
        if count < AGGREGATION_AMOUNT:
            return

        if not disconnected:
            final_top = self.top_by_client.get(client_id, [])
            final_top.sort(key=lambda item: item.amount, reverse=True)

            result = [
                (item.key, item.amount)
                for item in final_top
            ]

            self.results.send(MsgType.RESULT, client_id, message_id, "result", QueryId.Q4, result)
        self.results.send(MsgType.QUERY_END, client_id, message_id, "end", QueryId.Q4, disconnected)

    def _release_client(self, client_id):
        self.eofs.clear(client_id)
        self.state.clear(client_id)
        self.top_by_client.pop(client_id, None)
        self.results.clear(client_id)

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

        if message_type == MsgType.PARTIAL_TOP:
            top_parcial, = fields
            if not self.eofs.is_disconnected(client_id):
                self.state.save(client_id, message)
                self._process_data(client_id, top_parcial)
            self._all_tops_recieved(client_id, message_id, producer_id)
        elif message_type == MsgType.END_OF_RECORDS:
            logging.debug(
                "%s received %s for client %s from %s (message=%s, disconnected=%s)",
                "join", MsgType(message_type).name, client_id, producer_id,
                message_id.hex(), fields[-1],
            )
            disconnected, = fields
            if not disconnected:
                raise ValueError("Join expects a partial top or a cancellation EOF")
            self._all_tops_recieved(client_id, message_id, producer_id, disconnected=True)
        else:
            nack()
            return
        if message_type == MsgType.PARTIAL_TOP and not self.eofs.is_disconnected(client_id):
            self.state.mark_processed(client_id)
        if self.eofs.get(client_id) >= AGGREGATION_AMOUNT:
            self._release_client(client_id)
        self.last_received[producer_id] = (self.state.sequence, message_id)
        ack()

    def _recover_state(self, sequence, record):
        _, fields = deserialize_msg(record)
        client_id, message_id, producer_id, top_parcial = fields
        if self.eofs.is_disconnected(client_id):
            return
        self._process_data(client_id, top_parcial)
        last = self.last_received.get(producer_id)
        if last is None or sequence > last[0]:
            self.last_received[producer_id] = (sequence, message_id)

    def close(self):
        self.heartbeat.stop()
        for mom in [self.input_queue, self.output_exchange, self.results, self.eofs, self.state]:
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
        self.shutdown.run(self.input_queue, self.process_message, self.close)

def main():
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s.%(msecs)03d | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    join_filter = JoinFilter()
    join_filter.start()
    return 0


if __name__ == "__main__":
    sys.exit(main())
