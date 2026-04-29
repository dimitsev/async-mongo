import asyncio
import argparse
import atexit
import logging
import pickle
import signal
import struct
import time
import traceback
import typing
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path

import pymongo

from ..options import Options
from ..link_resolvers import get_link_resolver
from ..process_fns import get_process_fn
from ..cache import get_cache_sink
from .logging import DEFAULT_LOG_PATH, setup_logging, install_asyncio_exception_handler


log = logging.getLogger("async_mongo.server")


FRAME_HEADER_FORMAT = "!II" # uint32, uint32 (8 bytes)
FRAME_HEADER = struct.Struct(FRAME_HEADER_FORMAT)

CLIENT_INACTIVITY_TIMEOUT = 5.0  # seconds; activity is measured by `get_progress`

_SERVER_OWNED_KEYS = [
    "n_workers_resolver",
    "n_threads_consumer",
    "n_workers_cache_writer",
    "n_threads_client",
    "loading_queue_size",
    "processing_queue_size",
    "stream_queue_size",
    "transfer_buffer_size",
    "cache_writer_batch_size",
]


def _new_progress() -> dict:
    return {
        "n_docs": None,
        "producer": 0,
        "resolver": 0,
        "consumer": 0,
        "cache_writer": 0,
        "error": None,
    }


@dataclass
class Run:
    
    run_id: str
    progress: dict
    stream_queue: asyncio.Queue
    stream_claimed: bool = False
    transfer_buffer_size: int | None = None

    ### for cancellation via `_aborter` ###
    stream_writer: asyncio.StreamWriter | None = None
    task: asyncio.Task | None = None
    last_client_activity: float = field(default_factory=time.monotonic)
    client_active: bool = True
    stream_open: bool = False


class ProcessingService:

    def __init__(self, loop):
        self._loop = loop
        self._runs: dict[str, Run] = {}
        self._n_bytes_run_id = len(self._new_run_id())
        self._server_opt = Options.m1()


    def _new_run_id(self) -> str:
        while True:
            run_id = uuid.uuid4().hex
            if run_id not in self._runs:
                return run_id


    async def _handle_stream(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ):

        """Streams length-prefixed pickled docs to one client. The client
        must write its run_id (`self._n_bytes_run_id` ASCII bytes) first
        so we know which run's queue to drain."""

        run_id = None
        run = None
        try:
            run_id = (await reader.readexactly(self._n_bytes_run_id)).decode("ascii")
            run = self._runs.get(run_id)
            if run is None:
                log.warning("stream: unknown run_id=%r, dropping connection", run_id)
                return
            if run.stream_claimed:
                log.warning("stream: run_id=%s already has a client, dropping connection", run_id)
                return
            run.stream_claimed = True
            run.stream_open = True
            run.stream_writer = writer
            log.info("stream: client attached, run_id=%s", run_id)

            batch_queue: asyncio.Queue = asyncio.Queue(maxsize=1)

            async def filler():
                batch = bytearray()
                end_of_stream = False
                while run.client_active and not end_of_stream:
                    while (
                        run.client_active
                        and not end_of_stream
                        and len(batch) < run.transfer_buffer_size
                    ):
                        try:
                            idx, doc_pickled = await asyncio.wait_for(run.stream_queue.get(), timeout=0.5)
                        except asyncio.TimeoutError:
                            continue # re-check `client_active` so an idle queue can't hide an abort
                        if doc_pickled is None:
                            end_of_stream = True
                        else:
                            batch += FRAME_HEADER.pack(idx, len(doc_pickled))
                            batch += doc_pickled
                    if batch and run.client_active:
                        data = bytes(batch)
                        batch.clear()
                        while run.client_active:
                            try:
                                await asyncio.wait_for(batch_queue.put(data), timeout=0.5)
                                break
                            except asyncio.TimeoutError:
                                continue # re-check `client_active` so a stalled sender can't hide an abort
                try:
                    batch_queue.put_nowait(None)
                except asyncio.QueueFull:
                    pass # sender will exit on `client_active` going false

            async def sender():
                while run.client_active:
                    try:
                        data = await asyncio.wait_for(batch_queue.get(), timeout=0.5)
                    except asyncio.TimeoutError:
                        continue
                    if data is None:
                        break
                    writer.write(data)
                    await writer.drain() # `transport.abort()` unblocks this

            async with asyncio.TaskGroup() as tg:
                tg.create_task(filler())
                tg.create_task(sender())
        except Exception:
            log.exception("stream handler crashed (run_id=%r)", run_id)
        finally:
            writer.close()
            try:
                await writer.wait_closed() # wait for TCP connection to close (= all data reaches client)
            except Exception:
                log.exception("stream: error while closing writer (run_id=%r)", run_id)
            if run is not None:
                run.stream_open = False
                log.info("stream: closed, run_id=%s", run_id)


    def get_progress(self, run_id: str) -> dict:
        run = self._runs[run_id]
        run.last_client_activity = time.monotonic()
        return dict(run.progress)


    async def _aborter(self, run: Run):
        try:
            while (time_until_cancel := run.last_client_activity + CLIENT_INACTIVITY_TIMEOUT - time.monotonic()) > 0:
                await asyncio.sleep(max(0.1, time_until_cancel))
            
            if run.task.done() and not run.stream_open:
                log.info("aborter: exited naturally, run_id=%s", run.run_id)
                return
            
            run.client_active = False
            log.warning("aborter: client inactive >%.1fs, cancelling run_id=%s", CLIENT_INACTIVITY_TIMEOUT, run.run_id)

            if not run.task.done():
                run.task.cancel()
                while not run.task.done():
                    try:
                        await asyncio.wait_for(run.stream_queue.get(), timeout=0.5)
                        # drain so `_run`'s `finally: stream_queue.put(None)`
                        # doesn't block on a full queue (which would leave
                        # `run.task` not-done and stall this aborter loop)
                    except asyncio.TimeoutError:
                        pass

            if run.stream_open:
                run.stream_writer.transport.abort()
                # unblocks `await writer.[...]` in `_handle_stream`
        except Exception:
            log.exception("aborter crashed (run_id=%s)", run.run_id)


    def start(
        self,
        opts: dict,
        extract_fn_kwargs: dict,
        find_kwargs: dict,
    ) -> dict:

        overridden = {}
        for k in _SERVER_OWNED_KEYS:
            server_value = getattr(self._server_opt, k)
            if opts[k] != server_value:
                overridden[k] = (opts[k], server_value)

        if overridden:
            log.info(
                "start: overrode %d client-supplied opt(s): %s",
                len(overridden),
                ", ".join(f"{k}: {c!r}->{s!r}" for k, (c, s) in overridden.items()),
            )
        
        for k in _SERVER_OWNED_KEYS:
            opts[k] = getattr(self._server_opt, k)

        opt = Options(**opts)

        allowed_extract_fns = ["tweezers"]

        if opt.extract_fn_factory not in allowed_extract_fns:
            raise ValueError(f"`load_remote()` supports only `opt.extract_fn_factory in {allowed_extract_fns}`. Use `load_local()`.")

        if opt.keep_pictures:
            raise ValueError(f"`load_remote()` does not support `opt.keep_pictures=True`. Use `load_local()`.")

        extract_fn_factory = opt.resolve_runtime(extract_fn_kwargs)

        run = Run(
            run_id = self._new_run_id(),
            progress = _new_progress(),
            stream_queue = asyncio.Queue(maxsize=opt.stream_queue_size),
            transfer_buffer_size = opt.transfer_buffer_size,
        )
        self._runs[run.run_id] = run

        async def _run():
            log.info("run started: run_id=%s, mongo=%s:%d, db=%s", run.run_id, opt.mongo_host, opt.mongo_port, opt.database)
            try:
                async with pymongo.asynchronous.mongo_client.AsyncMongoClient(opt.mongo_host, opt.mongo_port) as mongo:
                    await self._find_and_process(
                        run = run,
                        mongo = mongo,
                        opt = opt,
                        extract_fn_kwargs = extract_fn_kwargs,
                        find_kwargs = find_kwargs,
                        extract_fn_factory = extract_fn_factory,
                    )
            except asyncio.CancelledError:
                log.info("run cancelled: run_id=%s", run.run_id)
                raise
            except Exception as e:
                log.exception("run failed: run_id=%s", run.run_id)
                run.progress["error"] = {
                    "type": type(e).__name__,
                    "module": type(e).__module__,
                    "args": [repr(a) for a in e.args],
                    "attrs": {k: repr(v) for k, v in vars(e).items()},
                    "traceback": "".join(traceback.format_exception(e)),
                }
            else:
                log.info("run finished: run_id=%s", run.run_id)
            finally:
                await run.stream_queue.put((-1, None))
                self._loop.call_later(60, self._runs.pop, run.run_id, None) # in seconds

        run.task = self._loop.create_task(_run())
        self._loop.create_task(self._aborter(run))

        bar_descriptions = {
            "producer": ("exp. shots (network)", opt.show_producer_progress),
            "resolver": ("pictures (network)", opt.show_resolver_progress),
            "consumer": ("processing (CPU)", opt.show_consumer_progress),
        }
        if opt.do_cache_writes:
            bar_descriptions["cache_writer"] = ("cache writing (network)", opt.show_cache_writer_progress)
        
        return {
            "run_id": run.run_id,
            "bar_descriptions": bar_descriptions,
            "frame_header_format": FRAME_HEADER_FORMAT,
        }


    async def _find_and_process(
        self,
        run: Run,
        mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient,
        opt: Options,
        extract_fn_kwargs: dict,
        find_kwargs: dict,
        extract_fn_factory: typing.Callable,
    ):
        link_resolver = get_link_resolver(opt)

        process_fn = get_process_fn(
            extract_fn = extract_fn_factory(**extract_fn_kwargs),
            opt = opt,
        )

        doc_coll = mongo[opt.database][opt.doc_collection]
        if opt.do_cache_writes:
            cache_coll = mongo[opt.database][opt.cache_collection]

        count_kwargs = {k: v for k, v in find_kwargs.items() if k in ["skip", "limit", "collation", "hint"]}
        n_docs = await doc_coll.count_documents(find_kwargs.get("filter", {}), **count_kwargs)

        run.progress["n_docs"] = n_docs
        
        loading_queue = asyncio.Queue(maxsize=opt.loading_queue_size)
        processing_queue = asyncio.Queue(maxsize=opt.processing_queue_size)
        if opt.do_cache_writes:
            cache_queue = asyncio.Queue(maxsize=opt.cache_queue_size)

        async def producer():
            async with doc_coll.find(**find_kwargs) as cursor:
                idx = 0
                async for doc in cursor:
                    await loading_queue.put((idx, doc))
                    run.progress["producer"] += 1
                    idx += 1
                for _ in range(opt.n_workers_resolver):
                    await loading_queue.put((-1, None))

        async def resolver():
            async with link_resolver(mongo=mongo, opt=opt) as resolve:
                
                async def worker():
                    while True:
                        idx, doc = await loading_queue.get()
                        if doc is None:
                            break
                        doc_resolved = await resolve(doc)
                        await processing_queue.put((idx, doc_resolved))
                        run.progress["resolver"] += 1
                
                async with asyncio.TaskGroup() as tg:
                    for _ in range(opt.n_workers_resolver):
                        tg.create_task(worker())

                for _ in range(opt.n_threads_consumer+1):
                    await processing_queue.put((-1, None))

        loop = self._loop
        if opt.do_cache_writes:
            cache_sink = get_cache_sink(cache_queue=cache_queue, opt=opt)

        async def consumer():

            def process_and_pickle(doc: dict) -> tuple[bytes, dict]:
                doc_processed, extracted = process_fn(doc)
                return pickle.dumps(doc_processed), extracted

            with ThreadPoolExecutor(max_workers=opt.n_threads_consumer) as executor:
                
                async def worker():
                    while True:
                        idx, doc = await processing_queue.get()
                        if doc is None:
                            break
                        doc_pickled, extracted = await loop.run_in_executor(executor, process_and_pickle, doc)
                        await run.stream_queue.put((idx, doc_pickled))
                        run.progress["consumer"] += 1
                        if opt.do_cache_writes:
                            await cache_sink(extracted)
                
                async with asyncio.TaskGroup() as tg:
                    for _ in range(opt.n_threads_consumer+1):
                        tg.create_task(worker())
            
            if opt.do_cache_writes:
                for _ in range(opt.n_workers_cache_writer):
                    await cache_queue.put(None)
        
        if opt.do_cache_writes:
            async def cache_writer():
                    
                    async def worker():
                        batch = []
                        
                        while True:
                            docs = await cache_queue.get()
                            if docs is None:
                                break
                            if docs:
                                batch += docs
                                if len(batch) >= opt.cache_writer_batch_size:
                                    await cache_coll.insert_many(batch)
                                    batch = []
                            run.progress["cache_writer"] += 1
                        
                        if batch:
                            await cache_coll.insert_many(batch)
                        
                    async with asyncio.TaskGroup() as tg:
                        for _ in range(opt.n_workers_cache_writer):
                            tg.create_task(worker())
        
        async with asyncio.TaskGroup() as tg:
            tg.create_task(producer())
            tg.create_task(resolver())
            tg.create_task(consumer())
            if opt.do_cache_writes:
                tg.create_task(cache_writer())


def serve(
    rpc_bind: str,
    rpc_port: int,
    stream_bind: str,
    stream_port: int,
    log_file: str | Path | None = None,
):
    r"""Start the NAS processing server. Blocks until SIGINT/SIGTERM.

    Run from the command line::

        async-mongo-serve --rpc-port 5000

    Logs and unpropagated exceptions are written to `log_file` (default
    `~/.async-mongo/server.log`) and mirrored to stderr. On startup, an
    existing log is preserved as `<log_file>.previous`."""
    from sipyco.asyncio_tools import atexit_register_coroutine
    from sipyco.pc_rpc import Server as RPCServer

    log_path = Path(log_file) if log_file is not None else DEFAULT_LOG_PATH
    setup_logging(log_path)

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    install_asyncio_exception_handler(loop, log)
    atexit.register(loop.close)

    service = ProcessingService(loop)

    rpc_server = RPCServer({"processing": service}, allow_parallel=True)
    loop.run_until_complete(rpc_server.start(rpc_bind, rpc_port))
    atexit_register_coroutine(rpc_server.stop, loop=loop)

    stream_server = loop.run_until_complete(
        asyncio.start_server(service._handle_stream, stream_bind, stream_port)
    )

    log.info("server ready: rpc=%s:%d, stream=%s:%d", rpc_bind, rpc_port, stream_bind, stream_port)

    shutdown = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, shutdown.set)
    try:
        loop.run_until_complete(shutdown.wait())
    except Exception:
        log.exception("serve(): unhandled exception in main loop")
        raise
    finally:
        log.info("server shutting down")
        stream_server.close()
        loop.run_until_complete(stream_server.wait_closed())


def _cli():
    parser = argparse.ArgumentParser(description="async_mongo NAS processing server")
    parser.add_argument("--rpc-bind", default="0.0.0.0", help="RPC bind address (default: 0.0.0.0)")
    parser.add_argument("--rpc-port", type=int, default=5555, help="RPC port (default: 5555)")
    parser.add_argument("--stream-bind", default="0.0.0.0", help="Stream bind address (default: 0.0.0.0)")
    parser.add_argument("--stream-port", type=int, default=5556, help="Stream port (default: 5556)")
    parser.add_argument("--log-file", default=str(DEFAULT_LOG_PATH), help=f"Log file path (default: {DEFAULT_LOG_PATH})")
    args = parser.parse_args()
    serve(
        rpc_bind = args.rpc_bind,
        rpc_port = args.rpc_port,
        stream_bind = args.stream_bind,
        stream_port = args.stream_port,
        log_file = args.log_file,
    )


if __name__ == "__main__":
    _cli()
