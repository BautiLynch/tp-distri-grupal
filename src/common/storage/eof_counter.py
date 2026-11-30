import logging
import os

from common.storage.wal import WriteAheadLog
from common.message_protocol.fields import encode_fields, decode_fields


class EofCounter:
    def __init__(self, directory, expected):
        self.directory = directory
        self.expected = expected
        os.makedirs(directory, exist_ok=True)
        self.wals = {}
        self.counts = {}
        self.received = {}
        self.disconnected = set()

    def get(self, client_id):
        return self.counts.get(client_id, 0)

    def is_disconnected(self, client_id):
        return client_id in self.disconnected

    def save(self, client_id, key, disconnected=False):
        received = self.received.setdefault(client_id, set())
        cancelled = self.is_disconnected(client_id) or disconnected
        if key in received and cancelled == self.is_disconnected(client_id):
            return self.get(client_id)
        count = self.get(client_id) + (key not in received)
        if client_id not in self.wals:
            path = os.path.join(self.directory, f"{client_id}.wal")
            self.wals[client_id] = WriteAheadLog(path)
        self.wals[client_id].save(encode_fields(count, key, cancelled))
        self.counts[client_id] = count
        if cancelled:
            self.disconnected.add(client_id)
        received.add(key)
        logging.debug(
            "Received EOF for client %s from %s (%s/%s, disconnected=%s, counter=%s)",
            client_id, key, count, self.expected, cancelled, self.directory,
        )
        return count

    def clear(self, client_id):
        count = self.get(client_id)
        disconnected = self.is_disconnected(client_id)
        wal = self.wals.pop(client_id, None)
        if wal is not None:
            wal.delete()
        self.counts.pop(client_id, None)
        self.received.pop(client_id, None)
        self.disconnected.discard(client_id)
        if wal is not None:
            logging.debug(
                "Released EOF state for client %s (%s/%s, disconnected=%s, counter=%s)",
                client_id, count, self.expected, disconnected, self.directory,
            )

    def recover(self):
        for filename in os.listdir(self.directory):
            if not filename.endswith(".wal"):
                continue
            client_id = int(filename[:-4])
            wal = WriteAheadLog(os.path.join(self.directory, filename))
            self.wals[client_id] = wal
            record = wal.read()
            while record is not None:
                status, pending = record
                try:
                    fields = decode_fields(pending)
                    if len(fields) == 2:
                        count, key = fields
                        disconnected = False
                    else:
                        count, key, disconnected = fields
                    valid = 0 < count <= self.expected and isinstance(disconnected, bool)
                except (ValueError, TypeError):
                    valid = False
                if not valid:
                    logging.warning("Discarding unreadable EOF count for client %s", client_id)
                    wal.discard()
                    self.counts.pop(client_id, None)
                    self.received.pop(client_id, None)
                    self.disconnected.discard(client_id)
                    break
                self.counts[client_id] = count
                self.received.setdefault(client_id, set()).add(key)
                if disconnected:
                    self.disconnected.add(client_id)
                record = wal.read()
            if client_id in self.counts:
                logging.debug(
                    "Recovered EOF state for client %s (%s/%s, disconnected=%s, counter=%s)",
                    client_id, self.get(client_id), self.expected,
                    self.is_disconnected(client_id), self.directory,
                )

    def close(self):
        for wal in self.wals.values():
            wal.close()
