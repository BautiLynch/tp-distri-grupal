from collections import Counter
import os
import logging
import sys

from common import middleware, hashing
from common.heartbeat import HeartbeatSender
from common.shutdown import GracefulShutdown
from common.storage.message_publisher import MessagePublisher
from common.message_protocol.internal import MsgType, deserialize_msg

ID = os.environ["ID"]
MOM_HOST = os.environ["MOM_HOST"]
MONITOR_IPS = os.environ["MONITOR_IPS"].split(",")
HEARTBEAT_PORT = int(os.environ["HEARTBEAT_PORT"])
HEARTBEAT_INTERVAL = int(os.environ.get("HEARTBEAT_INTERVAL", 5))
INPUT_EXCHANGE = os.environ["INPUT_EXCHANGE"]
OUTPUT_EXCHANGE = os.environ["OUTPUT_EXCHANGE"]

STOPWORDS_PATH = os.environ.get("STOPWORDS_PATH", "stopwords")
AGGREGATION_AMOUNT = int(os.environ["AGGREGATION_AMOUNT"])
FILTER_YEAR_AMOUNT = int(os.environ["FILTER_YEAR_AMOUNT"])
FILTER_LANGUAGE_AMOUNT = int(os.environ["FILTER_LANGUAGE_AMOUNT"])
AVERAGE_AMOUNT = int(os.environ["AVERAGE_AMOUNT"])
WORD_BATCH_SIZE = int(os.environ.get("WORD_BATCH_SIZE", "1000"))
if not (AGGREGATION_AMOUNT == FILTER_LANGUAGE_AMOUNT >= 1) or FILTER_YEAR_AMOUNT < 1:
    raise ValueError("aggregation y filter_language deben tener la misma cantidad de replicas; filter_year debe tener al menos una")


class Splitter:
    def __init__(self):
        self.heartbeat = HeartbeatSender(
            MONITOR_IPS, HEARTBEAT_PORT, f"splitter_{ID}", HEARTBEAT_INTERVAL
        )
        self.shutdown = GracefulShutdown()
        self.last_received = {}
        self.input_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, INPUT_EXCHANGE, [ID], consume=True, queue_name=f"splitter_{ID}"
        )
        self.output_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, OUTPUT_EXCHANGE,
            [f"words_{index}" for index in range(FILTER_LANGUAGE_AMOUNT)]
            + [f"urls_{index}" for index in range(FILTER_YEAR_AMOUNT)], consume=False
        )

        self.publisher = MessagePublisher(
            self.output_exchange, f"storage/splitter_{ID}_publisher", f"splitter_{ID}", get_routing_key=self._routing_key
        )
        self.stopwords = self._load_stopwords("english") | self._load_stopwords("french")

    def _routing_key(self, message_type, client_id, fields):
        if message_type == MsgType.WORD_SUMMARY_BATCH:
            return f"words_{fields[0]}"
        if message_type == MsgType.URL_AMOUNT_BATCH:
            return f"urls_{fields[0]}"
        return None

    def _load_stopwords(self, language):
        file_path = os.path.join(STOPWORDS_PATH, f"{language}.txt")
        with open(file_path, "r", encoding="utf-8") as file:
            stopwords_list = [line.strip() for line in file]

        return set(stopwords_list)

    def _split_and_send(self, client_id, message_id, articles):
        frequencies = Counter()
        languages = {}
        amounts = {}
        for url, language, date_modified, abstract in articles:
            text = "".join(char if char.isalnum() or char == "_" else " " for char in abstract.lower())
            words = Counter(word for word in text.split() if word not in self.stopwords and not word.isdecimal())
            if not words:
                continue
            frequencies.update(words.keys())
            for word in words:
                languages.setdefault(word, set()).add(language)
            url_key = f"{client_id}_{url}"
            partition = (hashing.get_hash_key(url_key, FILTER_YEAR_AMOUNT),
                         hashing.get_hash_key(url_key, AVERAGE_AMOUNT))
            amounts.setdefault(partition, []).append((url, date_modified, sum(words.values())))

        summaries = {}
        for word, count in frequencies.items():
            destination = hashing.get_hash_key(f"{client_id}_{word}", FILTER_LANGUAGE_AMOUNT)
            summaries.setdefault(destination, []).append((word, count, sorted(languages[word])))
        for destination, rows in summaries.items():
            self.publisher.send_batches(MsgType.WORD_SUMMARY_BATCH, client_id, message_id,
                                        f"words:{destination}", rows, destination, size=WORD_BATCH_SIZE)
        for (year, average), rows in amounts.items():
            self.publisher.send_batches(MsgType.URL_AMOUNT_BATCH, client_id, message_id,
                                        f"amount:{year}:{average}", rows, year, average)

    def process_message(self, message, ack, nack):
        try:
            message_type, fields = deserialize_msg(message)
            client_id, message_id, producer_id, *fields = fields
            if self.last_received.get(producer_id) == message_id:
                ack()
                return

            if message_type in (MsgType.SPLITTER_ARTICLE, MsgType.SPLITTER_ARTICLE_BATCH):
                articles = fields[0] if message_type == MsgType.SPLITTER_ARTICLE_BATCH else [fields]
                self._split_and_send(client_id, message_id, articles)

            elif message_type == MsgType.END_OF_RECORDS:
                logging.debug(
                    "%s received %s for client %s from %s (message=%s, disconnected=%s)",
                    f"splitter_{ID}", MsgType(message_type).name, client_id, producer_id,
                    message_id.hex(), fields[-1],
                )
                disconnected, = fields
                self.publisher.send(message_type, client_id, message_id, "end", disconnected)
                self._release_client(client_id)

            else:
                raise ValueError(f"Unexpected splitter message type: {message_type}")

        except Exception:
            logging.exception("Could not process splitter input")
            nack()
            raise
        self.last_received[producer_id] = message_id
        ack()

    def _release_client(self, client_id):
        self.publisher.clear(client_id)

    def close(self):
        self.heartbeat.stop()
        for mom in [self.input_exchange, self.output_exchange, self.publisher]:
            try:
                mom.close()
            except Exception as e:
                logging.error(f"Error closing message middleware: {e}")

    def start(self):
        try:
            self.publisher.recover()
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
    splitter = Splitter()
    splitter.start()
    return 0


if __name__ == "__main__":
    sys.exit(main())
