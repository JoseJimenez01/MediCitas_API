from __future__ import annotations

import asyncio
import fcntl
import os
import socket
import sys
from pathlib import Path

from load.publication import initialize_locks, lock

CONTROL = Path(os.environ.get("MEDICITAS_CONTROL", "/opt/medicitas/control"))
BIND = ("0.0.0.0", 10000)
BACKEND = ("127.0.0.1", 10001)
SESSION_TIMEOUT_SECONDS = 180


async def copy(source: asyncio.StreamReader, destination: asyncio.StreamWriter) -> None:
    while data := await source.read(65536):
        destination.write(data)
        await destination.drain()


async def session(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    backend = None
    try:
        with lock(
            CONTROL / "queries.lock", fcntl.LOCK_SH | fcntl.LOCK_NB, read_only=True
        ):
            if (CONTROL / "publishing.json").exists():
                return
            backend_reader, backend = await asyncio.wait_for(
                asyncio.open_connection(*BACKEND), timeout=3
            )
            streams = [
                asyncio.create_task(copy(reader, backend)),
                asyncio.create_task(copy(backend_reader, writer)),
            ]
            try:
                await asyncio.wait(
                    streams,
                    timeout=SESSION_TIMEOUT_SECONDS,
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                for stream in streams:
                    stream.cancel()
                await asyncio.gather(*streams, return_exceptions=True)
                backend.transport.abort()
                writer.transport.abort()
    except (OSError, asyncio.TimeoutError):
        pass
    finally:
        writer.close()
        if backend is not None:
            backend.close()


async def serve() -> None:
    try:
        initialize_locks(CONTROL)
    except PermissionError:
        pass
    server = await asyncio.start_server(session, *BIND)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    if sys.argv[1:] == ["health"]:
        for address in (("127.0.0.1", BIND[1]), BACKEND):
            with socket.create_connection(address, 2):
                pass
    else:
        asyncio.run(serve())
