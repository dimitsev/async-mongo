import asyncio
from concurrent.futures import ThreadPoolExecutor
import ctypes
from dataclasses import dataclass, field
import logging
import multiprocessing
import multiprocessing.connection
import multiprocessing.queues
import queue
import time
import uuid

from .child import _child, FRAME_HEADER_FORMAT
from ..options import Options


log = logging.getLogger("async_mongo.server")


@dataclass
class Run:

    run_id: str # for unique identification
    # dynamically generated `multiprocessing.sharedctypes.c_long_Array_5`, int64: https://docs.python.org/3/library/array.html#module-array
    progress_array: ctypes.Array[ctypes.c_long] # for child process
    error_queue: multiprocessing.queues.Queue # for child process
    transfer_buffer_size: int # for `_streamer`
    recv_conn: multiprocessing.connection.Connection # for `_streamer` and `_aborter`
    process: multiprocessing.context.SpawnProcess # for `_aborter`

    ### for `_aborter` ###
    stream_claimed: bool = False
    stream_task: asyncio.Task | None = None
    last_client_activity: float = field(default_factory=time.monotonic)
    cached_error: dict | None = None


def new_run_id(runs: dict) -> str:
    while True:
        run_id = uuid.uuid4().hex
        if run_id not in runs:
            return run_id


N_BYTES_RUN_ID = len(new_run_id({}))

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


class ProcessingService:

    def __init__(self, loop):
        self._loop = loop
        self._runs: dict[str, Run] = {}
        self._server_opt = Options.m1()
        self._mp_ctx = multiprocessing.get_context("spawn")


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

        recv_conn, send_conn = self._mp_ctx.Pipe(duplex=False)
        # layout of `progress_array`: [producer, resolver, consumer, cache_writer, n_docs].
        # n_docs starts at -1 ("not yet computed") so we can distinguish from 0.
        progress_array = self._mp_ctx.Array("q", [0, 0, 0, 0, -1], lock=False)
        error_queue = self._mp_ctx.Queue(maxsize=1)

        process = self._mp_ctx.Process(
            target = _child,
            name = f"async_mongo-child-{opt.mongo_host}",
            kwargs = dict(
                send_conn = send_conn,
                progress_array = progress_array,
                error_queue = error_queue,
                opts = opts,
                extract_fn_kwargs = extract_fn_kwargs,
                find_kwargs = find_kwargs,
            ),
            daemon = True,
        )
        process.start()
        send_conn.close() # if this handle stayed open, `recv_conn.recv_bytes()` would block forever during shutdown

        run = Run(
            run_id = new_run_id(self._runs), # for unique identification
            progress_array = progress_array, # for child process
            error_queue = error_queue, # for child process
            transfer_buffer_size = opt.transfer_buffer_size, # for `_streamer`
            recv_conn = recv_conn, # for `_streamer` and `_aborter`
            process = process, # for `_aborter`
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


    def get_progress(self, run_id: str) -> dict:
        
        run = self._runs[run_id]
        run.last_client_activity = time.monotonic()
        
        n_docs = run.progress_array[0]
        
        if run.cached_error is None:
            try:
                run.cached_error = run.error_queue.get_nowait()
                log.warning("run %s reported error: %s", run_id, run.cached_error.get("type"))
            except queue.Empty:
                pass
        
        return {
            "n_docs": n_docs if n_docs >= 0 else None,
            "producer": run.progress_array[1],
            "resolver": run.progress_array[2],
            "consumer": run.progress_array[3],
            "cache_writer": run.progress_array[4],
            "error": run.cached_error,
        }


    async def _streamer(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ):
        """Streams length-prefixed pickled docs to one client. Frames
        come from the find-and-process subprocess via `run.recv_conn`,
        get coalesced into batches of at least `opt.transfer_buffer_size`
        bytes, and are written to the TCP stream. The client must send
        its run_id (`N_BYTES_RUN_ID` ASCII bytes) first."""

        run_id = None
        run = None
        try:
            run_id = (await reader.readexactly(N_BYTES_RUN_ID)).decode("ascii")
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

            with ThreadPoolExecutor(max_workers=1, thread_name_prefix=f"stream-recv-{run_id}") as recv_executor:
                loop = asyncio.get_running_loop()
                batch_queue = asyncio.Queue(maxsize=1)

                async def filler():
                    batch = bytearray()
                    try:
                        while True:
                            try:
                                frame = await loop.run_in_executor(recv_executor, run.recv_conn.recv_bytes)
                            except (EOFError, OSError):
                                break # child closed its end (natural finish or termination)
                            
                            batch.extend(frame)

                            if len(batch) >= run.transfer_buffer_size:
                                await batch_queue.put(memoryview(batch))
                                batch = bytearray()
                        
                        if batch:
                            await batch_queue.put(memoryview(batch))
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
            writer.close()
            try:
                await writer.wait_closed() # wait for TCP connection to close (= all data reaches client)
            except Exception:
                log.exception("stream: error while closing writer (run_id=%r)", run_id)
            if run is not None:
                try:
                    run.recv_conn.close()
                except Exception:
                    pass
                log.info("stream: closed, run_id=%s", run_id)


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
            run.recv_conn.close()
        except Exception:
            pass
