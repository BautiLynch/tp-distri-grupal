import os
import logging
import sys

from datetime import datetime
from common import middleware, hashing
from common.heartbeat import HeartbeatSender
from common.shutdown import GracefulShutdown
from common.storage.message_publisher import MessagePublisher
from common.storage.eof_counter import EofCounter
from common.message_protocol.internal import deserialize_msg, MsgType

ID = os.environ["ID"]
MOM_HOST = os.environ["MOM_HOST"]
MONITOR_IPS = os.environ["MONITOR_IPS"].split(",")
HEARTBEAT_PORT = int(os.environ["HEARTBEAT_PORT"])
HEARTBEAT_INTERVAL = int(os.environ.get("HEARTBEAT_INTERVAL", 5))
INPUT_EXCHANGE = os.environ["INPUT_EXCHANGE"]
AVERAGE_EXCHANGE = os.environ["AVERAGE_EXCHANGE"]
AVERAGE_AMOUNT = int(os.environ.get("AVERAGE_AMOUNT"))
FILTER_AVERAGE_EXCHANGE = os.environ["FILTER_AVERAGE_EXCHANGE"]
FILTER_AVERAGE_AMOUNT = int(os.environ.get("FILTER_AVERAGE_AMOUNT"))
SPLITTER_AMOUNT = int(os.environ["SPLITTER_AMOUNT"])
STORAGE_PATH = os.environ.get("STORAGE_PATH", "storage")
YEAR = int(os.environ.get("YEAR"))


class FilterYear:

    def __init__(self):
        self.heartbeat = HeartbeatSender(
            MONITOR_IPS, HEARTBEAT_PORT, f"filter_year_{ID}", HEARTBEAT_INTERVAL
        )
        self.shutdown = GracefulShutdown()
        self.last_received = {}
        self.input_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, INPUT_EXCHANGE, [f"urls_{ID}"], consume=True, queue_name=f"filter_year_{ID}"
        )
        self.output_exchange_average = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, AVERAGE_EXCHANGE, [f"{index}" for index in range(AVERAGE_AMOUNT)], consume=False
        )
        self.output_exchange_filter_average = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, FILTER_AVERAGE_EXCHANGE, [f"{index}" for index in range(FILTER_AVERAGE_AMOUNT)], consume=False
        )

        self.averages = MessagePublisher(
            self.output_exchange_average, f"{STORAGE_PATH}/filter_year_{ID}_average_publisher", f"filter_year_{ID}",
            get_routing_key=self._average_routing_key,
        )
        self.baselines = MessagePublisher(
            self.output_exchange_filter_average, f"{STORAGE_PATH}/filter_year_{ID}_baseline_publisher", f"filter_year_{ID}",
            get_routing_key=lambda kind, client_id, fields: "baseline" if kind == MsgType.BASELINE_BATCH else None,
        )
        self.eofs = EofCounter(f"{STORAGE_PATH}/filter_year_{ID}_eofs", SPLITTER_AMOUNT)

    def _average_routing_key(self, message_type, client_id, fields):
        if message_type == MsgType.URL_AMOUNT_BATCH:
            return fields[0]
        return None

    def process_message(self, message, ack, nack):
        message_type, fields = deserialize_msg(message)
        client_id, message_id, producer_id, *fields = fields
        if (self.last_received.get(producer_id) == message_id
                or (self.baselines.last is not None and self.averages.last is not None
                    and self.baselines.last[0] == message_id == self.averages.last[0]
                    and "end" in self.baselines.last[1]
                    and "end" in self.averages.last[1])):
            ack()
            return

        if message_type == MsgType.URL_AMOUNT_BATCH and self.eofs.is_disconnected(client_id):
            self.last_received[producer_id] = message_id
            ack()
            return

        if message_type == MsgType.URL_AMOUNT_BATCH:
            rows = fields[-1]
            baseline = []
            candidates = {}
            for url, date, amount in rows:
                if datetime.fromisoformat(date.replace("Z", "+00:00")).year <= YEAR:
                    baseline.append((url, amount))
                else:
                    destination = hashing.get_hash_key(f"{client_id}_{url}", AVERAGE_AMOUNT)
                    candidates.setdefault(destination, []).append((url, date, amount))
            if baseline:
                self.baselines.send(MsgType.BASELINE_BATCH, client_id, message_id, "base", baseline)
            for destination, batch in candidates.items():
                self.averages.send_batches(
                    MsgType.URL_AMOUNT_BATCH, client_id, message_id,
                    f"candidates:{destination}", batch, destination,
                )

        elif message_type == MsgType.END_OF_RECORDS:
            logging.debug(
                "%s received %s for client %s from %s (message=%s, disconnected=%s)",
                f"filter_year_{ID}", MsgType(message_type).name, client_id, producer_id,
                message_id.hex(), fields[-1],
            )
            disconnected, = fields
            count = self.eofs.save(client_id, producer_id, disconnected)
            disconnected = self.eofs.is_disconnected(client_id)

            if count == SPLITTER_AMOUNT:
                self.baselines.send(MsgType.BASELINE_END, client_id, message_id, "end", disconnected)
                self.averages.send(message_type, client_id, message_id, "end", disconnected)
                self._release_client(client_id)

        else:
            nack()
            return
        self.last_received[producer_id] = message_id
        ack()

    def _release_client(self, client_id):
        self.eofs.clear(client_id)
        self.baselines.clear(client_id)
        self.averages.clear(client_id)

    def close(self):
        self.heartbeat.stop()
        for mom in [self.input_exchange, self.output_exchange_average, self.output_exchange_filter_average, self.averages, self.baselines, self.eofs]:
            try:
                mom.close()
            except Exception as e:
                logging.error(f"Error closing message middleware: {e}")

    def start(self):
        try:
            self.eofs.recover()
            baseline_client = self.baselines.recover()
            average_client = self.averages.recover()
            if (self.baselines.last is not None and self.averages.last is not None
                    and baseline_client == average_client
                    and self.baselines.last[0] == self.averages.last[0]
                    and "end" in self.baselines.last[1]
                    and "end" in self.averages.last[1]):
                self._release_client(baseline_client)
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
    filter_average = FilterYear()
    filter_average.start()
    return 0


if __name__ == "__main__":
    sys.exit(main())
