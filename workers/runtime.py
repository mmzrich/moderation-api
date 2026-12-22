import asyncio
import os
import signal

from prometheus_client import start_http_server


def shutdown_event() -> asyncio.Event:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(signum, stop.set)
    return stop


def start_metrics(default_port: int) -> None:
    start_http_server(
        int(os.getenv("METRICS_PORT", str(default_port))),
        addr=os.getenv("METRICS_HOST", "0.0.0.0"),
    )


async def wait_for_shutdown(stop: asyncio.Event, delay: float) -> None:
    try:
        await asyncio.wait_for(stop.wait(), timeout=delay)
    except TimeoutError:
        pass
