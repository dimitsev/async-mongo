import asyncio
import atexit
import pickle
import signal
import struct
import threading
from concurrent.futures import ThreadPoolExecutor

import psutil
import pymongo.asynchronous.mongo_client
from sipyco.asyncio_tools import atexit_register_coroutine
from sipyco.pc_rpc import Server as RPCServer

from find_and_process import _default_LinkResolver, _default_process_fn

FRAME_HEADER = struct.Struct("!I")
CACHE_BATCH_SIZE = 100
CACHE_BATCH_TIMEOUT = 0.5


class ProcessingService:

    def __init__(self, loop, mongo_ip="127.0.0.1", mongo_port=27017):
        self._loop = loop
        self._mongo_ip = mongo_ip
        self._mongo_port = mongo_port
        self._progress = {
            "n_docs": 0, "producer": 0, "resolver": 0, "consumer": 0,
            "done_processing": False, "error": None,
        }
        self._stream_queue = asyncio.Queue()
        self._lock = threading.Lock()

    def start(self, database: str, collection: str,
              find_kwargs: dict = None, n_threads: int = None,
              loading_queue_size: int = 0,
              processing_queue_size: int = 1000,
              stream_queue_size: int = 500,
              resolver_concurrency: int = 18) -> dict:
        find_kwargs = find_kwargs or {}
        with self._lock:
            self._progress = {
                "n_docs": 0, "producer": 0, "resolver": 0, "consumer": 0,
                "done_processing": False, "error": None,
            }
        self._stream_queue = asyncio.Queue(maxsize=stream_queue_size)
        self._loading_queue_size = loading_queue_size
        self._processing_queue_size = processing_queue_size
        self._resolver_concurrency = resolver_concurrency
        self._loop.create_task(self._run(database, collection, find_kwargs, n_threads))
        return {
            "bar_descriptions": {
                "producer": "exp. shots (network)",
                "resolver": "pictures (network)",
                "consumer": "processing (CPU)",
            },
            "frame_header_format": "!I",
        }

    def get_progress(self) -> dict:
        with self._lock:
            return dict(self._progress)

    async def _handle_stream(self, reader, writer):
        """Streams length-prefixed pickled docs to one client."""
        try:
            while True:
                data = await self._stream_queue.get()
                if data is None:
                    break
                writer.write(FRAME_HEADER.pack(len(data)) + data)
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    async def _run(self, database, collection, find_kwargs, n_threads):
        try:
            async with pymongo.asynchronous.mongo_client.AsyncMongoClient(
                self._mongo_ip, self._mongo_port
            ) as mongo:
                await self._find_and_process(
                    mongo, database, collection,
                    link_resolver=_default_LinkResolver,
                    process_fn=_default_process_fn,
                    n_threads=n_threads,
                    **find_kwargs,
                )
        except Exception as e:
            with self._lock:
                self._progress["error"] = str(e)
        finally:
            with self._lock:
                self._progress["done_processing"] = True
            await self._stream_queue.put(None)

    async def _find_and_process(self, mongo, database, collection,
                                 link_resolver, process_fn, n_threads, **find_kwargs):
        coll = mongo[database][collection]
        cache_coll = mongo[database]["cache"]
        count_allowed = ["skip", "limit", "collation", "hint"]
        count_kwargs = {k: v for k, v in find_kwargs.items() if k in count_allowed}
        n_docs = await coll.count_documents(find_kwargs.get("filter", {}), **count_kwargs)

        with self._lock:
            self._progress["n_docs"] = n_docs

        if n_threads is None:
            n_threads = psutil.cpu_count(logical=False) - 1

        loading_queue = asyncio.Queue(maxsize=self._loading_queue_size)
        processing_queue = asyncio.Queue(maxsize=self._processing_queue_size)
        cache_queue = asyncio.Queue() # unbounded: cache entries are small and threads must never block on the handoff
        loop = self._loop

        def cache_sink(entry: dict) -> None:
            # fire-and-forget: consumer threads never block on cache writes
            loop.call_soon_threadsafe(cache_queue.put_nowait, entry)

        # `process_fn` may be a factory awaiting a cache_sink. Call it if so.
        if callable(process_fn) and getattr(process_fn, "is_process_fn_factory", False):
            process_fn = process_fn(cache_sink)
        
        async def producer():
            async with coll.find(**find_kwargs) as cursor:
                async for doc in cursor:
                    await loading_queue.put(doc)
                    with self._lock:
                        self._progress["producer"] += 1
                await loading_queue.put(None)
        
        async def resolver():
            sem = asyncio.Semaphore(self._resolver_concurrency)
            async with link_resolver(mongo, database, collection) as resolve:

                async def resolve_and_enqueue(doc):
                    async with sem:
                        doc_resolved = await resolve(doc)
                    await processing_queue.put(doc_resolved)
                    with self._lock:
                        self._progress["resolver"] += 1

                pending = set()

                while True:
                    doc = await loading_queue.get()
                    if doc is None:
                        break
                    task = asyncio.create_task(resolve_and_enqueue(doc))
                    pending.add(task)
                    task.add_done_callback(pending.discard)

                await asyncio.gather(*pending)
                await processing_queue.put(None)

        async def consumer():
            try:
                with ThreadPoolExecutor(max_workers=n_threads) as executor:
                    futures = []
                    while True:
                        doc = await processing_queue.get()
                        if doc is None:
                            break

                        def process_and_append(d):
                            result = process_fn(d)
                            data = pickle.dumps(result)
                            asyncio.run_coroutine_threadsafe(
                                self._stream_queue.put(data), loop
                            ).result()
                            with self._lock:
                                self._progress["consumer"] += 1

                        futures.append(loop.run_in_executor(executor, process_and_append, doc))
                    await asyncio.gather(*futures)
            finally:
                # always signal cache_writer so it cannot hang if the consumer raises
                await cache_queue.put(None)

        async def cache_writer():
            batch = []
            deadline = None
            while True:
                if not batch:
                    entry = await cache_queue.get()
                    if entry is None:
                        break
                    batch.append(entry)
                    deadline = loop.time() + CACHE_BATCH_TIMEOUT
                else:
                    remaining = max(0.0, deadline - loop.time())
                    try:
                        entry = await asyncio.wait_for(cache_queue.get(), timeout=remaining)
                    except asyncio.TimeoutError:
                        await cache_coll.insert_many(batch)
                        batch = []
                        deadline = None
                        continue
                    if entry is None:
                        await cache_coll.insert_many(batch)
                        batch = []
                        break
                    batch.append(entry)
                    if len(batch) >= CACHE_BATCH_SIZE:
                        await cache_coll.insert_many(batch)
                        batch = []
                        deadline = None
            if batch:
                await cache_coll.insert_many(batch)

        await asyncio.gather(producer(), resolver(), consumer(), cache_writer())


def main():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    atexit.register(loop.close)

    service = ProcessingService(loop, mongo_ip="127.0.0.1", mongo_port=27017)

    rpc_server = RPCServer({"processing": service}, allow_parallel=True)
    loop.run_until_complete(rpc_server.start("0.0.0.0", 5000))
    atexit_register_coroutine(rpc_server.stop, loop=loop)

    stream_server = loop.run_until_complete(
        asyncio.start_server(service._handle_stream, "0.0.0.0", 5001)
    )

    shutdown = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, shutdown.set)
    try:
        loop.run_until_complete(shutdown.wait())
    finally:
        stream_server.close()
        loop.run_until_complete(stream_server.wait_closed())


if __name__ == "__main__":
    main()
