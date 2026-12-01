import os
import logging
import sys
import time
import urllib.error
import urllib.request

from common import middleware
from common.heartbeat import HeartbeatSender
from common.shutdown import GracefulShutdown
from common.storage.eof_counter import EofCounter
from common.storage.message_publisher import MessagePublisher
from common.message_protocol.internal import deserialize_msg, MsgType
from common.message_protocol.queries import QueryId

ID = os.environ["ID"]
MOM_HOST = os.environ["MOM_HOST"]
MONITOR_IPS = os.environ["MONITOR_IPS"].split(",")
HEARTBEAT_PORT = int(os.environ["HEARTBEAT_PORT"])
HEARTBEAT_INTERVAL = int(os.environ.get("HEARTBEAT_INTERVAL", 5))
OUTPUT_EXCHANGE = os.environ["OUTPUT_EXCHANGE"]
INPUT_EXCHANGE = os.environ["INPUT_EXCHANGE"]
FILTER_YEAR_PLUS_AMOUNT = int(os.environ["FILTER_YEAR_PLUS_AMOUNT"])
IMAGE_TIMEOUT = float(os.environ.get("IMAGE_TIMEOUT", "10"))
IMAGE_USER_AGENT = os.environ.get(
    "IMAGE_USER_AGENT", "tp-distribuidos/0.0 (https://github.com/BautiLynch/tp-distri-grupal.git)"
)
IMAGE_RATE_LIMIT_DELAY = 60


class ImageGetter:
    def __init__(self):
        self.heartbeat = HeartbeatSender(
            MONITOR_IPS, HEARTBEAT_PORT, f"image_getter_{ID}", HEARTBEAT_INTERVAL
        )
        self.shutdown = GracefulShutdown()
        self.last_received = {}
        self.input_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, INPUT_EXCHANGE, [ID], consume=True, queue_name=f"image_getter_{ID}"
        )
        self.output_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, OUTPUT_EXCHANGE, [], consume=False
        )

        self.results = MessagePublisher(self.output_exchange, f"storage/image_getter_{ID}_publisher", f"image_getter_{ID}")
        self.eofs = EofCounter(f"storage/image_getter_{ID}_eofs", FILTER_YEAR_PLUS_AMOUNT)
        self.rate_limited_until = 0

    def _get_image(self, image_url):
        if not image_url or time.time() < self.rate_limited_until:
            return b""

        request = urllib.request.Request(image_url, headers={"User-Agent": IMAGE_USER_AGENT})
        with urllib.request.urlopen(request, timeout=IMAGE_TIMEOUT) as response:
            return response.read()

    def process_message(self, message, ack, nack):
        message_type, fields = deserialize_msg(message)
        client_id, message_id, producer_id, *fields = fields
        if (self.last_received.get(producer_id) == message_id
                or (self.results.last is not None
                    and self.results.last[0] == message_id
                    and "end" in self.results.last[1])):
            ack()
            return

        if message_type == MsgType.GET_IMAGE and self.eofs.is_disconnected(client_id):
            self.last_received[producer_id] = message_id
            ack()
            return

        if message_type == MsgType.GET_IMAGE:
            url, name, image_url = fields
            try:
                image = self._get_image(image_url)
            except Exception as error:
                status_code = getattr(error, "code", None)
                logging.debug(
                    "Could not download image: image_url=%s error_code=%s message=%s",
                    image_url, status_code if status_code is not None else "N/A",
                    getattr(error, "reason", error),
                )
                if status_code == 403:
                    nack()
                    return
                if isinstance(error, urllib.error.HTTPError) and status_code == 429:
                    with error:
                        retry_after = error.headers.get("Retry-After", "")
                    try:
                        delay = int(retry_after)
                    except ValueError:
                        delay = IMAGE_RATE_LIMIT_DELAY
                    self.rate_limited_until = time.time() + delay
                    logging.debug("Wikimedia returned 429; skipping downloads for %s seconds", delay)
                image = b""
            self.results.send(MsgType.RESULT, client_id, message_id, "", QueryId.Q2, name, url, image)

        elif message_type == MsgType.END_OF_RECORDS:
            logging.debug(
                "%s received %s for client %s from %s (message=%s, disconnected=%s)",
                f"image_getter_{ID}", MsgType(message_type).name, client_id, producer_id,
                message_id.hex(), fields[-1],
            )
            disconnected, = fields
            count = self.eofs.save(client_id, producer_id, disconnected)
            disconnected = self.eofs.is_disconnected(client_id)
            if count == FILTER_YEAR_PLUS_AMOUNT:
                self.results.send(MsgType.QUERY_END, client_id, message_id, "end", QueryId.Q2, disconnected)
                self._release_client(client_id)

        else:
            nack()
            return
        self.last_received[producer_id] = message_id
        ack()

    def _release_client(self, client_id):
        self.eofs.clear(client_id)
        self.results.clear(client_id)

    def close(self):
        self.heartbeat.stop()
        for resource in (self.input_exchange, self.output_exchange, self.results, self.eofs):
            try:
                resource.close()
            except Exception:
                logging.exception("Error closing image getter resource")

    def start(self):
        try:
            self.eofs.recover()
            client_id = self.results.recover()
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
    image_getter = ImageGetter()
    image_getter.start()
    return 0


if __name__ == "__main__":
    sys.exit(main())
