import asyncio
import argparse
import atexit
import signal

from .parent import ProcessingService
from .logging import setup_logging, install_asyncio_exception_handler
from ..options import DEFAULT_RPC_BIND, DEFAULT_RPC_PORT, DEFAULT_LOG_PATH


def serve(
    rpc_bind: str = DEFAULT_RPC_BIND,
    rpc_port: int = DEFAULT_RPC_PORT,
    log_file: str = str(DEFAULT_LOG_PATH),
):
    r"""Starts the RPC server that exposes the processing service to remote clients.
    Blocks until SIGINT/SIGTERM.
    Logs and unpropagated exceptions are written to `log_file` and mirrored to stderr.
    On startup, an existing log is preserved as `<log_file>.previous`."""

    # configure logging
    log = setup_logging(log_file)

    # configure event loop
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    install_asyncio_exception_handler(loop, log)
    atexit.register(loop.close)
    
    from sipyco.pc_rpc import Server
    from sipyco.asyncio_tools import atexit_register_coroutine

    # configure `rpc_server` that exposes the processing service to remote clients
    rpc_server = Server({"processing": ProcessingService(loop)}, allow_parallel=True)
    loop.run_until_complete(rpc_server.start(rpc_bind, rpc_port))
    atexit_register_coroutine(rpc_server.stop, loop=loop)
    log.info("server ready: rpc=%s:%d", rpc_bind, rpc_port)

    # configure shutdown signals
    shutdown = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, shutdown.set)
    
    # run event loop, so `rpc_server` can react to incoming requests
    try:
        loop.run_until_complete(shutdown.wait())
    except Exception:
        log.exception("serve(): unhandled exception in main loop")
        raise
    finally:
        log.info("server shutting down")


def _cli():
    r"""Run from the command line as `async-mongo-serve [options]`."""
    parser = argparse.ArgumentParser(description="async_mongo NAS processing server")
    
    parser.add_argument("--rpc-bind", default=DEFAULT_RPC_BIND, help=f"RPC bind address (default: {DEFAULT_RPC_BIND})")
    parser.add_argument("--rpc-port", type=int, default=DEFAULT_RPC_PORT, help=f"RPC port (default: {DEFAULT_RPC_PORT})")
    parser.add_argument("--log-file", default=str(DEFAULT_LOG_PATH), help=f"Log file path (default: {DEFAULT_LOG_PATH})")

    serve(**vars(parser.parse_args()))


if __name__ == "__main__":
    _cli()
