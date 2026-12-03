import os
import logging
import sys

from datetime import datetime
from common import middleware, hashing
from common.heartbeat import HeartbeatSender
from common.shutdown import GracefulShutdown
from common.storage.message_publisher import MessagePublisher
from common.message_protocol.internal import deserialize_msg, MsgType
from common.message_protocol.queries import QueryId

ID = os.environ["ID"]
MOM_HOST = os.environ["MOM_HOST"]
MONITOR_IPS = os.environ["MONITOR_IPS"].split(",")
HEARTBEAT_PORT = int(os.environ["HEARTBEAT_PORT"])
HEARTBEAT_INTERVAL = int(os.environ.get("HEARTBEAT_INTERVAL", 5))
INPUT_EXCHANGE = os.environ["INPUT_EXCHANGE"]
OUTPUT_EXCHANGE_1 = os.environ["OUTPUT_EXCHANGE_1"]
OUTPUT_EXCHANGE_2 = os.environ["OUTPUT_EXCHANGE_2"]
IMAGE_GETTER_PREFIX = os.environ["IMAGE_GETTER_PREFIX"]
IMAGE_GETTER_AMOUNT = int(os.environ["IMAGE_GETTER_AMOUNT"])
LANGUAGE = os.environ.get("LANGUAGE")
SECTIONS = os.environ.get("SECTIONS").split(",")
YEAR = int(os.environ["YEAR"])


class FilterYearPlus:
    def __init__(self):

        self.heartbeat = HeartbeatSender(
            MONITOR_IPS, HEARTBEAT_PORT, f"filter_{ID}", HEARTBEAT_INTERVAL
        )

        self.shutdown = GracefulShutdown()
        self.last_received = {}
        self.input_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, INPUT_EXCHANGE, [ID], consume=True, queue_name=f"filter_{ID}"
        )
        self.output_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, OUTPUT_EXCHANGE_1, [], consume=False
        )
        self.output_exchange_image = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, OUTPUT_EXCHANGE_2, [f"{index}" for index in range(IMAGE_GETTER_AMOUNT)], consume=False
        )

        self.sections = {section.lower() for section in SECTIONS}
        self.results = MessagePublisher(self.output_exchange, f"storage/filter_{ID}_publisher", f"filter_{ID}")
        self.images = MessagePublisher(
            self.output_exchange_image, f"storage/filter_{ID}_images_publisher", f"filter_{ID}",
            get_routing_key=self._image_routing_key,
        )

    def _image_routing_key(self, message_type, client_id, fields):
        if message_type == MsgType.GET_IMAGE:
            url = fields[0]
            return hashing.get_hash_key(f"{client_id}_{url}", IMAGE_GETTER_AMOUNT)
        return None

    def process_message(self, message, ack, nack):
        try:
            message_type, fields = deserialize_msg(message)
            client_id, message_id, producer_id, *fields = fields
            if self.last_received.get(producer_id) == message_id:
                ack()
                return

            if message_type == MsgType.FILTER_ARTICLE_BATCH:
                articles = fields[0]
                matches = []
                for index, (name, url, language, date_modified, image_url, sections) in enumerate(articles):
                    if datetime.fromisoformat(date_modified.replace("Z", "+00:00")).year > YEAR:
                        continue
                    if language.lower() == LANGUAGE.lower():
                        matches.append((url, date_modified))
                    if self.sections.intersection(section.lower() for section in sections):
                        self.images.send(MsgType.GET_IMAGE, client_id, message_id, f"image:{index}",
                                         url, name, image_url)
                self.results.send_batches(MsgType.RESULT_BATCH, client_id, message_id, "q1", matches, QueryId.Q1)

            elif message_type == MsgType.END_OF_RECORDS:
                logging.debug(
                    "%s received %s for client %s from %s (message=%s, disconnected=%s)",
                    f"filter_{ID}", MsgType(message_type).name, client_id, producer_id,
                    message_id.hex(), fields[-1],
                )
                disconnected, = fields
                self.results.send(MsgType.QUERY_END, client_id, message_id, "end", QueryId.Q1, disconnected)
                self.images.send(MsgType.END_OF_RECORDS, client_id, message_id, "end", disconnected)
                self._release_client(client_id)
        except Exception:
            logging.exception("Error processing message")
            nack()
            raise

        self.last_received[producer_id] = message_id
        ack()

    def _release_client(self, client_id):
        self.results.clear(client_id)
        self.images.clear(client_id)

    def close(self):
        self.heartbeat.stop()
        for resource in (self.input_exchange, self.output_exchange, self.output_exchange_image, self.results, self.images):
            try:
                resource.close()
            except Exception:
                logging.exception("Error closing filter resource")

    def start(self):
        try:
            self.results.recover()
            self.images.recover()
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
    filter_average = FilterYearPlus()
    filter_average.start()
    return 0


if __name__ == "__main__":
    sys.exit(main())
