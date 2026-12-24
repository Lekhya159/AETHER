"""Graceful shutdown signals that also work on Windows."""

import asyncio
import signal


def stop_event() -> asyncio.Event:
    """An event set on SIGINT, SIGTERM or (Windows) CTRL_BREAK."""
    loop, event = asyncio.get_running_loop(), asyncio.Event()
    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), lambda *_: loop.call_soon_threadsafe(event.set))
    return event
