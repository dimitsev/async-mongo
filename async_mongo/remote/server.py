import asyncio
import argparse
import atexit
import logging
import pickle
import signal
import struct
import threading
import time
import tracemalloc
import traceback
import typing
import uuid
from concurrent.futures import ThreadPoolExecutor, Future, FIRST_COMPLETED, wait
from dataclasses import dataclass, field
from pathlib import Path

import pymongo

from ..options import Options
from ..link_resolvers import get_link_resolver
from ..process_fns import get_process_fn
from ..cache import get_cache_sink, get_cache_writer
from .logging import DEFAULT_LOG_PATH, setup_logging, install_asyncio_exception_handler


log = logging.getLogger("async_mongo.server")


FRAME_HEADER_FORMAT = "!I"
FRAME_HEADER = struct.Struct(FRAME_HEADER_FORMAT)

CLIENT_INACTIVITY_TIMEOUT = 5.0  # seconds; activity is measured by `get_progress`

# One-shot diagnostic for picture-retention investigation.
# `_log_traced_total` is microseconds (safe in the event-loop hot path).
# `_log_memsnap_async` is seconds (CPU-bound); it's offloaded to a worker
# thread so the asyncio loop keeps running, and is only called at run
# lifecycle endpoints (not from `get_progress`).
_DEBUG_MEMORY = True
_TRACEMALLOC_FRAMES = 10  # depth of each tracked allocation's stack
_MEMSNAP_INTERVAL = 10.0  # seconds; min spacing of mid-run total reports

if _DEBUG_MEMORY:
    tracemalloc.start(_TRACEMALLOC_FRAMES)


def _log_traced_total(label: str) -> None:
    if not _DEBUG_MEMORY:
        return
    current, peak = tracemalloc.get_traced_memory()
    log.info("memtotal %s | current=%d MB | peak=%d MB",
             label, current // 1024**2, peak // 1024**2)


def _take_memsnap_blocking(label: str, top_n: int = 3) -> str:
    snap = tracemalloc.take_snapshot()
    stats = snap.statistics("traceback")
    total_mb = sum(s.size for s in stats) // 1024**2
    lines = [f"memsnap {label} | tracked total = {total_mb} MB | top {top_n} allocators:"]
    for i, stat in enumerate(stats[:top_n], 1):
        lines.append(f"  [{i}] {stat.size // 1024**2} MB across {stat.count} blocks at:")
        for line in stat.traceback.format():
            lines.append(f"        {line.rstrip()}")
    return "\n".join(lines)


async def _log_memsnap_async(label: str, top_n: int = 3) -> None:
    if not _DEBUG_MEMORY:
        return
    loop = asyncio.get_running_loop()
    text = await loop.run_in_executor(None, _take_memsnap_blocking, label, top_n)
    log.info("%s", text)

_SERVER_OWNED_KEYS = [
    "n_semaphore_resolver",
    "n_threads_consumer",
    "n_semaphore_cache_writer",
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
        "newly_written": 0,
        "already_present": 0,
        "error": None,
    }


@dataclass
class Run:
    
    run_id: str
    lock: threading.Lock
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
    # one-shot signal completed by `_aborter` so consumer threads stuck on
    # `stream_queue.put` can wake instantly instead of polling
    client_gone: Future = field(default_factory=Future)
    # throttles `_log_memsnap` calls from `get_progress`
    last_memsnap_at: float = 0.0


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

            writer.transport.set_write_buffer_limits(
                high = run.transfer_buffer_size,
                low = run.transfer_buffer_size,
            )
            log.info("stream: client attached, run_id=%s", run_id)

            while run.client_active:
                doc_pickled = await run.stream_queue.get()
                if doc_pickled is None:
                    break
                writer.write(FRAME_HEADER.pack(len(doc_pickled)) + doc_pickled)
                await writer.drain() # blocks until asyncio buffer size < `run.transfer_buffer_size`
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
        now = time.monotonic()
        run.last_client_activity = now
        if _DEBUG_MEMORY and now - run.last_memsnap_at > _MEMSNAP_INTERVAL:
            run.last_memsnap_at = now
            _log_traced_total(f"midrun run_id={run.run_id} progress={run.progress}")
        with run.lock:
            return dict(run.progress)


    async def _aborter(self, run: Run):
        try:
            while (time_until_cancel := run.last_client_activity + CLIENT_INACTIVITY_TIMEOUT - time.monotonic()) > 0:
                await asyncio.sleep(max(0.1, time_until_cancel))
            
            if run.task.done() and not run.stream_open:
                log.info("aborter: exited naturally, run_id=%s", run.run_id)
                return
            
            run.client_active = False
            run.client_gone.set_result(None) # wakes consumer threads waiting on `stream_queue.put`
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
            lock = threading.Lock(),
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
                    await _log_memsnap_async(f"pre-mongo-close run_id={run.run_id}")
                await _log_memsnap_async(f"post-mongo-close run_id={run.run_id}")
            except asyncio.CancelledError:
                log.info("run cancelled: run_id=%s", run.run_id)
                raise
            except Exception as e:
                log.exception("run failed: run_id=%s", run.run_id)
                with run.lock:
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
                await run.stream_queue.put(None)
                await _log_memsnap_async(f"post-stream-close run_id={run.run_id}")
                self._loop.call_later(60, self._runs.pop, run.run_id, None) # in seconds

        run.task = self._loop.create_task(_run())
        self._loop.create_task(self._aborter(run))

        bar_descriptions = {
            "producer": ("exp. shots (network)", opt.show_producer_progress),
            "resolver": ("pictures (network)", opt.show_resolver_progress),
            "consumer": ("processing (CPU)", opt.show_consumer_progress),
        }
        bar_postfix_keys = {}
        if opt.use_cache and not opt.cache_lookup_latest:
            bar_descriptions["cache_writer"] = ("cache writing (network)", opt.show_cache_writer_progress)
            bar_postfix_keys["cache_writer"] = ["newly_written", "already_present"]
        return {
            "run_id": run.run_id,
            "bar_descriptions": bar_descriptions,
            "bar_postfix_keys": bar_postfix_keys,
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
        loop = self._loop

        if opt.do_cache_writes:
            cache_coll = mongo[opt.database][opt.cache_collection]
            cache_queue = asyncio.Queue()
            cache_sink = get_cache_sink(loop=loop, cache_queue=cache_queue, opt=opt)

        link_resolver = get_link_resolver(opt)

        process_fn = get_process_fn(
            extract_fn = extract_fn_factory(**extract_fn_kwargs),
            opt = opt,
            cache_sink = cache_sink if opt.do_cache_writes else None,
        )

        doc_coll = mongo[opt.database][opt.doc_collection]

        count_kwargs = {k: v for k, v in find_kwargs.items() if k in ["skip", "limit", "collation", "hint"]}
        n_docs = await doc_coll.count_documents(find_kwargs.get("filter", {}), **count_kwargs)

        with run.lock:
            run.progress["n_docs"] = n_docs

        loading_queue = asyncio.Queue(maxsize=opt.loading_queue_size)
        processing_queue = asyncio.Queue(maxsize=opt.processing_queue_size)

        async def producer():
            async with doc_coll.find(**find_kwargs) as cursor:
                async for doc in cursor:
                    await loading_queue.put(doc)
                    with run.lock:
                        run.progress["producer"] += 1
                await loading_queue.put(None)

        async def resolver():
            async with link_resolver(mongo=mongo, opt=opt) as resolve:
                sem = asyncio.Semaphore(opt.n_semaphore_resolver)

                async def resolve_and_enqueue(doc: dict):
                    async with sem:
                        doc_resolved = await resolve(doc)
                    await processing_queue.put(doc_resolved)
                    with run.lock:
                        run.progress["resolver"] += 1

                async with asyncio.TaskGroup() as tg:
                    while True:
                        doc = await loading_queue.get()
                        if doc is None:
                            break
                        tg.create_task(resolve_and_enqueue(doc))

                await processing_queue.put(None)

        async def consumer():

            def process_and_append(doc: dict):
                doc_pickled = pickle.dumps(process_fn(doc))
                put_fut = asyncio.run_coroutine_threadsafe(run.stream_queue.put(doc_pickled), loop)
                done, _ = wait([put_fut, run.client_gone], return_when=FIRST_COMPLETED)
                if put_fut not in done:
                    put_fut.cancel() # `client_gone` fired first; client is dead, drop this doc
                    return
                with run.lock:
                    run.progress["consumer"] += 1
            
            with ThreadPoolExecutor(max_workers=opt.n_threads_consumer) as executor:
                
                async def run_in_thread(doc: dict):
                    await loop.run_in_executor(executor, process_and_append, doc)
                
                async with asyncio.TaskGroup() as tg:
                    while True:
                        doc = await processing_queue.get()
                        if doc is None:
                            break
                        tg.create_task(run_in_thread(doc))
            
            if opt.do_cache_writes:
                await cache_queue.put(None)

        if opt.do_cache_writes:
            def on_batch_done(had_writes: list[bool]):
                n_total = len(had_writes)
                n_new = sum(had_writes)
                with run.lock:
                    run.progress["cache_writer"] += n_total
                    run.progress["newly_written"] += n_new
                    run.progress["already_present"] += n_total-n_new
            cache_writer = get_cache_writer(
                loop = loop,
                cache_queue = cache_queue,
                cache_coll = cache_coll,
                opt = opt,
                on_batch_done = on_batch_done,
            )
        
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
