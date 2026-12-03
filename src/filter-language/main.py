import os
import logging
import sys

from common import middleware
from common.heartbeat import HeartbeatSender
from common.shutdown import GracefulShutdown
from common.storage.message_publisher import MessagePublisher
from common.storage.eof_counter import EofCounter
from common.storage.state_log import StateLog
from common.message_protocol.batches import word_summary
from common.message_protocol.internal import deserialize_msg, MsgType
from common.message_protocol.queries import QueryId

ID = os.environ["ID"]
MOM_HOST = os.environ["MOM_HOST"]
MONITOR_IPS = os.environ["MONITOR_IPS"].split(",")
HEARTBEAT_PORT = int(os.environ["HEARTBEAT_PORT"])
HEARTBEAT_INTERVAL = int(os.environ.get("HEARTBEAT_INTERVAL", 5))
INPUT_EXCHANGE = os.environ["INPUT_EXCHANGE"]
OUTPUT_EXCHANGE = os.environ["OUTPUT_EXCHANGE"]
STORAGE_PATH = os.environ.get("STORAGE_PATH", "storage")
SPLITTER_AMOUNT = int(os.environ["SPLITTER_AMOUNT"])
EN_AND_FR = "en+fr"


class FilterLanguage:

    def __init__(self):
        self.heartbeat = HeartbeatSender(
            MONITOR_IPS, HEARTBEAT_PORT, f"filter_language_{ID}", HEARTBEAT_INTERVAL
        )
        self.shutdown = GracefulShutdown()
        self.last_received = {}
        self.state = StateLog(f"{STORAGE_PATH}/filter_language_{ID}_state")
        self.input_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, INPUT_EXCHANGE, [f"words_{ID}"], consume=True, queue_name=f"filter_language_{ID}"
        )
        self.output_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, OUTPUT_EXCHANGE, [], consume=False
        )

        self.eofs = EofCounter(f"{STORAGE_PATH}/filter_language_{ID}_eofs", SPLITTER_AMOUNT)

        self.words_by_client = {}
        self.results = MessagePublisher(self.output_exchange, f"{STORAGE_PATH}/filter_language_{ID}_publisher", f"filter_language_{ID}")

    def _update_words(self, client_id, summary):
        known = self.words_by_client.setdefault(client_id, {})
        matches = []
        for word, _, languages in summary:
            seen = known.get(word)
            if seen == EN_AND_FR:
                continue
            for language in languages:
                if language not in ("en", "fr") or language == seen:
                    continue
                if seen is None:
                    seen = known[word] = language
                else:
                    known[word] = EN_AND_FR
                    matches.append((word,))
                    break
        return matches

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
            matches = self._update_words(client_id, word_summary(message_type, fields))
            self.results.send_batches(MsgType.RESULT_BATCH, client_id, message_id, "q3", matches, QueryId.Q3)

        elif message_type == MsgType.END_OF_RECORDS:
            logging.debug(
                "%s received %s for client %s from %s (message=%s, disconnected=%s)",
                f"filter_language_{ID}", MsgType(message_type).name, client_id, producer_id,
                message_id.hex(), fields[-1],
            )
            disconnected, = fields
            count = self.eofs.save(client_id, producer_id, disconnected)
            disconnected = self.eofs.is_disconnected(client_id)
            if count == SPLITTER_AMOUNT:
                self.results.send(MsgType.QUERY_END, client_id, message_id, "end", QueryId.Q3, disconnected)
                self._release_client(client_id)
        else:
            nack()
            return
        
        if message_type == MsgType.WORD_SUMMARY_BATCH:
            self.state.mark_processed(client_id)
            
        self.last_received[producer_id] = (self.state.sequence, message_id)
        ack()

    def _release_client(self, client_id):
        self.eofs.clear(client_id)
        self.state.clear(client_id)
        self.words_by_client.pop(client_id, None)
        self.results.clear(client_id)

    def _recover_state(self, sequence, record):
        message_type, fields = deserialize_msg(record)
        client_id, message_id, producer_id, *fields = fields
        if self.eofs.is_disconnected(client_id):
            return
        self._update_words(client_id, word_summary(message_type, fields))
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
    filter_average = FilterLanguage()
    filter_average.start()
    return 0


if __name__ == "__main__":
    sys.exit(main())
