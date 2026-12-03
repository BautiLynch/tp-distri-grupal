"""END_OF_RECORDS, BASELINE_END y QUERY_END terminan con desconectado: bool."""

from enum import IntEnum, auto

from .fields import UINT32_SIZE, decode_fields, encode_fields


class MsgType(IntEnum):
    RESULT = 1
    QUERY_END = auto()
    PARTIAL_TOP = auto()
    END_OF_RECORDS = 5
    SPLITTER_ARTICLE = auto()
    GET_IMAGE = auto()
    FILTER_ARTICLE = auto()
    BASELINE_END = auto()
    WORD_BATCH = auto()
    HEARTBEAT = auto()
    ELECTION = auto()
    ELECTION_OK = auto()
    COORDINATOR = auto()
    Q5_CANDIDATE_BATCH = auto()
    FILTER_ARTICLE_BATCH = auto()
    SPLITTER_ARTICLE_BATCH = auto()
    WORD_SUMMARY_BATCH = auto()
    URL_AMOUNT_BATCH = auto()
    BASELINE_BATCH = auto()
    RESULT_BATCH = auto()


MESSAGE_TYPE_OFFSET = 0
PAYLOAD_SIZE_OFFSET = MESSAGE_TYPE_OFFSET + UINT32_SIZE
HEADER_SIZE = PAYLOAD_SIZE_OFFSET + UINT32_SIZE


def serialize_msg(message_type, *fields):
    MsgType(message_type)
    payload = encode_fields(*fields)
    return (
        int(message_type).to_bytes(UINT32_SIZE, "big")
        + len(payload).to_bytes(UINT32_SIZE, "big")
        + payload
    )


def deserialize_msg(message):
    if len(message) < HEADER_SIZE:
        raise ValueError("Incomplete internal header")

    message_type = int.from_bytes(
        message[MESSAGE_TYPE_OFFSET:PAYLOAD_SIZE_OFFSET], "big"
    )
    size = int.from_bytes(
        message[PAYLOAD_SIZE_OFFSET:HEADER_SIZE], "big"
    )

    if size != len(message) - HEADER_SIZE:
        raise ValueError(
            "Internal payload length does not match the message"
        )

    MsgType(message_type)
    fields = decode_fields(message[HEADER_SIZE:])
    return message_type, fields
