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

from .child import ProcessingWorker


log = logging.getLogger("async_mongo.server")


@dataclass
class Run:
    run_id: str
    error_queue: multiprocessing.queues.Queue
    # dynamically generated `multiprocessing.sharedctypes.c_long_Array_5`, int64: https://docs.python.org/3/library/array.html#module-array
    progress_array: ctypes.Array[ctypes.c_long]
    process: multiprocessing.context.SpawnProcess
    cached_error: dict | None = None
    last_client_activity: float = field(default_factory=time.monotonic)


def new_run_id(runs: dict) -> str:
    while True:
        run_id = uuid.uuid4().hex
        if run_id not in runs:
            return run_id


N_BYTES_RUN_ID = len(new_run_id({}))

CLIENT_INACTIVITY_TIMEOUT = 5.0  # seconds; activity is measured by `get_progress`
CHILD_JOIN_TIMEOUT = 5.0 # seconds


class ProcessingService:

    def __init__(self, loop):
        self._loop = loop
        self._runs: dict[str, Run] = {}

        if "forkserver" in multiprocessing.get_all_start_methods():
            self._mp_ctx = multiprocessing.get_context("forkserver")
            self._mp_ctx.set_forkserver_preload(["async_mongo.remote.child"])
            log.info("multiprocessing context: forkserver (child modules preloaded)")
        else:
            self._mp_ctx = multiprocessing.get_context("spawn")
            log.info("multiprocessing context: spawn (forkserver unavailable on this platform)")


    def start(
        self,
        find_kwargs: dict,
        extract_fn_kwargs: dict,
        opts_load: dict,
        opts_pipe: dict,
    ) -> str:
        
        error_queue = self._mp_ctx.Queue(maxsize=1)
        # layout of `progress_array`: [producer, resolver, consumer, cache_writer, n_docs].
        # n_docs starts at -1 ("not yet computed") so we can distinguish from 0.
        progress_array = self._mp_ctx.Array("q", [-1, 0, 0, 0, 0], lock=False)

        process = self._mp_ctx.Process(
            target = ProcessingWorker,
            kwargs = dict(
                error_queue = error_queue,
                progress_array = progress_array,
                find_kwargs = find_kwargs,
                extract_fn_kwargs = extract_fn_kwargs,
                opts_load = opts_load,
                opts_pipe = opts_pipe,
            ),
            name = f"async_mongo-child-{opts_load['mongo_host']}",
            daemon = True,
        )
        process.start()

        run = Run(
            run_id = new_run_id(self._runs),
            error_queue = error_queue,
            progress_array = progress_array,
            process = process,
        )
        self._runs[run.run_id] = run

        log.info(
            "run started: run_id=%s, mongo=%s:%d, db=%s, child_pid=%s",
            run.run_id, opts_load["mongo_host"], opts_load["mongo_port"], opts_load["database"], process.pid,
        )

        self._loop.create_task(self._run_handler(run))

        return run.run_id


    def get_progress(self, run_id: str) -> dict:
        
        run = self._runs[run_id]
        run.last_client_activity = time.monotonic()
        
        if run.cached_error is None:
            try:
                run.cached_error = run.error_queue.get_nowait()
                log.warning("run %s reported error: %s", run_id, run.cached_error.get("type"))
            except queue.Empty:
                pass
        
        return {
            "n_docs": run.progress_array[0],
            "n_done": list(run.progress_array[1:5]),
            "done": not run.process.is_alive(),
            "error": run.cached_error,
        }


    async def _run_handler(self, run: Run):
        try:
            while (time_until_cancel := run.last_client_activity + CLIENT_INACTIVITY_TIMEOUT - time.monotonic()) > 0:
                await asyncio.sleep(max(0.1, time_until_cancel))

            if run.process.is_alive():

                log.warning(
                    "_run_handler: client inactive >%.1fs, killing run_id=%s (pid=%s)",
                    CLIENT_INACTIVITY_TIMEOUT, run.run_id, run.process.pid,
                )
                run.process.terminate()
                await asyncio.to_thread(run.process.join, timeout=CHILD_JOIN_TIMEOUT)

                if run.process.is_alive():
                    log.warning("_run_handler: SIGTERM ignored, sending SIGKILL (run_id=%s)", run.run_id)
                    run.process.kill()
                    await asyncio.to_thread(run.process.join)
                
            else:
                log.info("_run_handler: exited naturally, run_id=%s", run.run_id)
                await asyncio.sleep(CLIENT_INACTIVITY_TIMEOUT)
            
            self._runs.pop(run.run_id, None)
            
        except Exception:
            log.exception("_run_handler crashed (run_id=%s)", run.run_id)
