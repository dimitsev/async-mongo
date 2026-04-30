import asyncio
import argparse
import atexit
import logging
import multiprocessing as mp
import pickle
import queue as queue_module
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

# layout of `progress_array`: [producer, resolver, consumer, cache_writer, n_docs].
# n_docs starts at -1 ("not yet computed") so we can distinguish from 0.
_N_DOCS_IDX = 4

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


def _child_main(
    child_conn,
    progress_array,
    error_queue,
    opts: dict,
    extract_fn_kwargs: dict,
    find_kwargs: dict,
):
    r"""Entry point for the find-and-process subprocess. Runs in a fresh
    Python interpreter (spawn context). Owns its own asyncio loop, mongo
    connection pool and CPU thread pool. Contact with the parent is
    limited to: the pipe (`child_conn`, framed pickled docs), the shared
    progress array, and a one-shot error queue."""
    try:
        opt = Options(**opts)
        extract_fn_factory = opt.resolve_runtime(extract_fn_kwargs)
        asyncio.run(_child_async_main(
            child_conn = child_conn,
            progress_array = progress_array,
            opt = opt,
            extract_fn_kwargs = extract_fn_kwargs,
            find_kwargs = find_kwargs,
            extract_fn_factory = extract_fn_factory,
        ))
    except Exception as e:
        try:
            error_queue.put_nowait({
                "type": type(e).__name__,
                "module": type(e).__module__,
                "args": [repr(a) for a in e.args],
                "attrs": {k: repr(v) for k, v in vars(e).items()},
                "traceback": "".join(traceback.format_exception(e)),
            })
        except Exception:
            pass
    finally:
        try:
            child_conn.close()
        except Exception:
            pass


async def _child_async_main(
    child_conn,
    progress_array,
    opt: Options,
    extract_fn_kwargs: dict,
    find_kwargs: dict,
    extract_fn_factory: typing.Callable,
):
    loop = asyncio.get_running_loop()
    send_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="child-pipe-send")

    try:
        async with pymongo.asynchronous.mongo_client.AsyncMongoClient(opt.mongo_host, opt.mongo_port) as mongo:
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
            progress_array[_N_DOCS_IDX] = n_docs

            loading_queue = asyncio.Queue(maxsize=opt.loading_queue_size)
            processing_queue = asyncio.Queue(maxsize=opt.processing_queue_size)
            if opt.do_cache_writes:
                cache_queue = asyncio.Queue(maxsize=opt.cache_queue_size)

            async def producer():
                async with doc_coll.find(**find_kwargs) as cursor:
                    idx = 0
                    async for doc in cursor:
                        await loading_queue.put((idx, doc))
                        progress_array[0] += 1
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
                            progress_array[1] += 1

                    async with asyncio.TaskGroup() as tg:
                        for _ in range(opt.n_workers_resolver):
                            tg.create_task(worker())

                    for _ in range(opt.n_threads_consumer + 1):
                        await processing_queue.put((-1, None))

            if opt.do_cache_writes:
                cache_sink = get_cache_sink(cache_queue=cache_queue, opt=opt)

            async def consumer():

                def process_and_pickle(doc: dict) -> tuple[bytes, dict]:
                    doc_processed, extracted = process_fn(doc)
                    return pickle.dumps(doc_processed), extracted

                with ThreadPoolExecutor(max_workers=opt.n_threads_consumer, thread_name_prefix="child-process") as executor:

                    async def worker():
                        while True:
                            idx, doc = await processing_queue.get()
                            if doc is None:
                                break
                            doc_pickled, extracted = await loop.run_in_executor(executor, process_and_pickle, doc)
                            frame = FRAME_HEADER.pack(idx, len(doc_pickled)) + doc_pickled
                            # serialise pipe writes through one thread; send_bytes blocks on a full pipe
                            await loop.run_in_executor(send_executor, child_conn.send_bytes, frame)
                            progress_array[2] += 1
                            if opt.do_cache_writes:
                                await cache_sink(extracted)

                    async with asyncio.TaskGroup() as tg:
                        for _ in range(opt.n_threads_consumer + 1):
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
                            progress_array[3] += 1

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
    finally:
        send_executor.shutdown(wait=True)


@dataclass
class Run:

    run_id: str
    transfer_buffer_size: int
    process: typing.Any  # mp.Process
    parent_conn: typing.Any  # mp.connection.Connection (read end of the pipe)
    progress_array: typing.Any  # mp.Array of int64
    error_queue: typing.Any  # mp.Queue (maxsize=1)

    stream_claimed: bool = False
    stream_task: asyncio.Task | None = None
    last_client_activity: float = field(default_factory=time.monotonic)
    cached_error: dict | None = None


class ProcessingService:

    def __init__(self, loop):
        self._loop = loop
        self._runs: dict[str, Run] = {}
        self._n_bytes_run_id = len(self._new_run_id())
        self._server_opt = Options.m1()
        self._mp_ctx = mp.get_context("spawn")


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

        """Streams length-prefixed pickled docs to one client. Frames
        come from the find-and-process subprocess via `run.parent_conn`,
        get coalesced into batches of at least `opt.transfer_buffer_size`
        bytes, and are written to the TCP stream. The client must send
        its run_id (`self._n_bytes_run_id` ASCII bytes) first."""

        run_id = None
        run = None
        recv_executor = None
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
            run.stream_task = asyncio.current_task()
            log.info("stream: client attached, run_id=%s", run_id)

            loop = asyncio.get_running_loop()
            recv_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix=f"stream-recv-{run_id}")
            batch_queue = asyncio.Queue(maxsize=1)

            async def filler():
                batch = bytearray()
                try:
                    while True:
                        try:
                            frame = await loop.run_in_executor(recv_executor, run.parent_conn.recv_bytes)
                        except (EOFError, OSError):
                            break # child closed its end (natural finish or termination)
                        batch += frame
                        if len(batch) >= run.transfer_buffer_size:
                            await batch_queue.put(bytes(batch))
                            batch.clear()
                    if batch:
                        await batch_queue.put(bytes(batch))
                finally:
                    await batch_queue.put(None)

            async def sender():
                while True:
                    data = await batch_queue.get()
                    if data is None:
                        break
                    writer.write(data)
                    await writer.drain()

            async with asyncio.TaskGroup() as tg:
                tg.create_task(filler())
                tg.create_task(sender())

        except Exception:
            log.exception("stream handler crashed (run_id=%r)", run_id)
        finally:
            if recv_executor is not None:
                recv_executor.shutdown(wait=False)
            writer.close()
            try:
                await writer.wait_closed() # wait for TCP connection to close (= all data reaches client)
            except Exception:
                log.exception("stream: error while closing writer (run_id=%r)", run_id)
            if run is not None:
                try:
                    run.parent_conn.close()
                except Exception:
                    pass
                log.info("stream: closed, run_id=%s", run_id)


    def get_progress(self, run_id: str) -> dict:
        run = self._runs[run_id]
        run.last_client_activity = time.monotonic()
        n_docs_raw = run.progress_array[_N_DOCS_IDX]
        if run.cached_error is None:
            try:
                run.cached_error = run.error_queue.get_nowait()
                log.warning("run %s reported error: %s", run_id, run.cached_error.get("type"))
            except queue_module.Empty:
                pass
        return {
            "n_docs": n_docs_raw if n_docs_raw >= 0 else None,
            "producer": run.progress_array[0],
            "resolver": run.progress_array[1],
            "consumer": run.progress_array[2],
            "cache_writer": run.progress_array[3],
            "error": run.cached_error,
        }


    async def _aborter(self, run: Run):
        try:
            while (time_until_cancel := run.last_client_activity + CLIENT_INACTIVITY_TIMEOUT - time.monotonic()) > 0:
                await asyncio.sleep(max(0.1, time_until_cancel))

            process_alive = run.process.is_alive()
            stream_done = run.stream_task is None or run.stream_task.done()

            if not process_alive and stream_done:
                log.info("aborter: exited naturally, run_id=%s", run.run_id)
                self._loop.call_later(60, self._cleanup_run, run.run_id) # 60s grace for late progress polls
                return

            log.warning("aborter: client inactive >%.1fs, killing run_id=%s (pid=%s)",
                        CLIENT_INACTIVITY_TIMEOUT, run.run_id, run.process.pid)

            if process_alive:
                run.process.terminate()
                await self._loop.run_in_executor(None, run.process.join, 5.0)
                if run.process.is_alive():
                    log.warning("aborter: SIGTERM ignored, sending SIGKILL (run_id=%s)", run.run_id)
                    run.process.kill()
                    await self._loop.run_in_executor(None, run.process.join)

            if run.stream_task is not None and not run.stream_task.done():
                run.stream_task.cancel()

            self._cleanup_run(run.run_id)
        except Exception:
            log.exception("aborter crashed (run_id=%s)", run.run_id)


    def _cleanup_run(self, run_id: str):
        run = self._runs.pop(run_id, None)
        if run is None:
            return
        try:
            run.parent_conn.close()
        except Exception:
            pass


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

        opt.resolve_runtime(extract_fn_kwargs) # populate `do_cache_writes` etc; child re-resolves for itself

        progress_array = self._mp_ctx.Array("q", [0, 0, 0, 0, -1], lock=False)
        error_queue = self._mp_ctx.Queue(maxsize=1)
        parent_conn, child_conn = self._mp_ctx.Pipe(duplex=False)

        process = self._mp_ctx.Process(
            target = _child_main,
            args = (child_conn, progress_array, error_queue, opts, extract_fn_kwargs, find_kwargs),
            name = f"async_mongo-child-{opt.mongo_host}",
        )
        process.daemon = True
        process.start()
        child_conn.close() # parent's write end ref must be closed for the child's close to surface as EOF here

        run = Run(
            run_id = self._new_run_id(),
            transfer_buffer_size = opt.transfer_buffer_size,
            process = process,
            parent_conn = parent_conn,
            progress_array = progress_array,
            error_queue = error_queue,
        )
        self._runs[run.run_id] = run

        log.info("run started: run_id=%s, mongo=%s:%d, db=%s, child_pid=%s",
                 run.run_id, opt.mongo_host, opt.mongo_port, opt.database, process.pid)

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
