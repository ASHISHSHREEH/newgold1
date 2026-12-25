"""Stop a second copy of the same bot: both would open every trade and move each other's stops."""

import socket

_BASE_PORT = 20_000  # below the range Windows hands out to other programs
_held: list[socket.socket] = []


def claim(magic: int) -> None:
    """Exit if another process runs a bot with this magic number.

    A local port is used as the lock, because the system frees it even after a crash.
    """
    lock = socket.socket()
    try:
        lock.bind(("127.0.0.1", _BASE_PORT + magic))
    except OSError:
        lock.close()
        raise SystemExit(f"This bot (magic number {magic}) is already running. Not starting a second one.")
    _held.append(lock)
