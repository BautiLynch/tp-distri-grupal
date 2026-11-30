import logging
import socket


def configure_keepalive(connection, idle=15, interval=5, probes=3):
    connection.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, idle)
    connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, interval)
    connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, probes)
    logging.debug(
        "TCP keepalive enabled (idle=%ss, interval=%ss, probes=%s)",
        idle, interval, probes,
    )
