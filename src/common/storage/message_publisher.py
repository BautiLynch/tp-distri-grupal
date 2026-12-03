import logging
import os

from common.message_protocol.internal import MsgType, serialize_msg
from common.message_protocol.fields import encode_fields, decode_fields
from common.message_protocol.batches import BATCH_SIZE, batches
from common.storage.wal import WriteAheadLog, PROCESSED


SEQUENCE_SIZE = 8


class MessagePublisher:
    def __init__(self, exchange, directory, producer_id, get_routing_key=None):
        self.exchange = exchange
        self.producer_id = producer_id
        self.get_routing_key = get_routing_key
        self.directory = directory
        os.makedirs(directory, exist_ok=True)
        self.wals = {}
        self.sequence = 0
        self.last = None # (message_id, set(keys unicas publicadas de este mensaje))

    def send(self, message_type, client_id, message_id, key="", *fields):
        if self.last is None or self.last[0] != message_id:
            self.last = (message_id, set())
        if key in self.last[1]:
            return
        new_message_id = encode_fields(self.producer_id, message_type, message_id, key)
        message = serialize_msg(
            message_type, client_id, new_message_id, self.producer_id, *fields,
        )
        if client_id not in self.wals:
            path = os.path.join(self.directory, f"{client_id}.wal")
            self.wals[client_id] = WriteAheadLog(path)
        sequence = self.sequence + 1
        record = sequence.to_bytes(SEQUENCE_SIZE, "big") + encode_fields(message_id, key)
        self.wals[client_id].save(record)
        self.sequence = sequence
        self._publish(message, message_type, client_id, fields)
        if message_type in (MsgType.END_OF_RECORDS, MsgType.BASELINE_END, MsgType.QUERY_END, MsgType.PARTIAL_TOP):
            logging.debug(
                "Published %s for client %s (message=%s, disconnected=%s, WAL=%s)",
                MsgType(message_type).name, client_id, message_id.hex(),
                False if message_type == MsgType.PARTIAL_TOP else fields[-1], self.wals[client_id].path,
            )
        self.last[1].add(key)

    def send_batches(self, message_type, client_id, message_id, key, rows, *fields, size=BATCH_SIZE):
        for part, chunk in enumerate(batches(rows, size=size)):
            self.send(message_type, client_id, message_id, f"{key}:{part}", *fields, chunk)

    def clear(self, client_id):
        wal = self.wals.pop(client_id, None)
        if wal is not None:
            wal.delete()

    def recover(self):
        self.last = None
        self.sequence = 0
        client_id = None
        for filename in os.listdir(self.directory):
            if not filename.endswith(".wal"):
                continue
            file_client = int(filename[:-4])
            wal = WriteAheadLog(os.path.join(self.directory, filename))
            self.wals[file_client] = wal
            last = None
            sequence = 0
            entry = wal.read()
            while entry is not None:
                status, record = entry
                sequence = int.from_bytes(record[:SEQUENCE_SIZE], "big")
                message_id, key = decode_fields(record[SEQUENCE_SIZE:])
                if last is None or last[0] != message_id:
                    last = (message_id, set())
                if status == PROCESSED:
                    last[1].add(key)
                entry = wal.read()
            if sequence > self.sequence:
                self.sequence = sequence
                self.last = last
                client_id = file_client
        return client_id

    def _publish(self, message, message_type, client_id, fields):
        routing_key = client_id
        if self.get_routing_key is not None:
            routing_key = self.get_routing_key(message_type, client_id, fields)
        if routing_key is None:
            self.exchange.send(message)
        else:
            self.exchange.send_to(message, routing_key=routing_key)
        self.wals[client_id].mark_processed()

    def close(self):
        for wal in self.wals.values():
            wal.close()
