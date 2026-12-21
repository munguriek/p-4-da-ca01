import json
from collections.abc import Iterator

import httpx

from .stream import iter_messages

RIS_URL = "https://ris-live.ripe.net/v1/stream/?format=json&client=routewatch"


# RIPE’s HTTP stream accepts collector and message-type filters through the X-RIS-Subscribe header
# https://ris-live.ripe.net/manual/
def iter_ris_messages(
    client: httpx.Client,
    *,
    collector: str = "rrc21",
) -> Iterator[bytes]:
    """Join original message payloads from RIS Live."""
    headers = {
        "User-Agent": "RouteWatch/0.1",
        "X-RIS-Subscribe": json.dumps(
            {
                "host": collector,
                "type": "UPDATE",
                "socketOptions": {"includeRaw": False},
            }
        ),
    }

    # Reference: HTTPX streaming responses and byte iteration
    # https://www.python-httpx.org/quickstart/#streaming-responses
    # https://www.python-httpx.org/api/
    with client.stream("GET", RIS_URL, headers=headers) as response:
        response.raise_for_status()
        yield from iter_messages(response.iter_bytes())
