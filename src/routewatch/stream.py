from collections.abc import Iterable, Iterator


class IncompleteMessageError(ValueError):
    """The source stream ended partway through a message."""


# https://github.com/encode/httpx/blob/master/httpx/_decoders.py
# HTTPX LineDecoder (BSD-3-Clause).
def iter_messages(
    chunks: Iterable[bytes], *, max_message_bytes: int = 8_000_000
) -> Iterator[bytes]:
    """Join incoming byte chunks into complete messages"""
    buffer = b""

    for chunk in chunks:
        buffer += chunk
        # References: NDJSON framing and Python binary sequence operations
        # https://github.com/ndjson/ndjson-spec#32-parsing
        # https://docs.python.org/3.12/library/stdtypes.html#bytes-and-bytearray-operations
        while b"\n" in buffer:
            message, buffer = buffer.split(b"\n", 1)
            message = message.removesuffix(b"\r")
            if len(message) > max_message_bytes:
                raise ValueError("Message exceeds maximum size")
            if message:
                yield message
        if len(buffer.removesuffix(b"\r")) > max_message_bytes:
            raise ValueError("Message exceeds maximum size")
    if buffer:
        raise IncompleteMessageError("Stream ended with an incomplete message")
