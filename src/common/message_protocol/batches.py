import os
from itertools import islice

from .internal import MsgType


BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "100"))


def batches(rows, *, size=BATCH_SIZE):
    if size <= 0:
        raise ValueError("Batch size must be positive")
    iterator = iter(rows)
    while chunk := list(islice(iterator, size)):
        yield chunk


def word_summary(message_type, fields):
    if message_type == MsgType.WORD_SUMMARY_BATCH:
        return fields[-1]
    language, words = fields
    return ((word, 1, (language,)) for word in words)
