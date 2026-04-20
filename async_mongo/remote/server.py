import asyncio
import argparse
import atexit
import pickle
import signal
import struct
import threading
from concurrent.futures import ThreadPoolExecutor

import psutil
import pymongo.asynchronous.mongo_client

from ..extract_fns import EXTRACT_FN_FACTORIES
from ..link_resolvers import get_link_resolver
from ..process_fns import get_process_fn
from ..cache import compute_extract_hashes, get_cache_sink, get_cache_writer

FRAME_HEADER = struct.Struct("!I")


class ProcessingService:

    def __init__(self, loop, mongo_ip="127.0.0.1", mongo_port=27017):
        self._loop = loop
        self._mongo_ip = mongo_ip
        self._mongo_port = mongo_port
        self._progress = {
            "n_docs": 0, "producer": 0, "resolver": 0, "consumer": 0,
            "cache_writer": 0, "cache_written": 0, "cache_cached": 0,
            "done_processing": False, "error": None,
        }
        self._stream_queue = asyncio.Queue()
        self._lock = threading.Lock()

    def start(self, database: str, doc_collection: str,
              find_kwargs: dict = None, n_threads: int = None,
              loading_queue_size: int = 0,
              processing_queue_size: int = 1000,
              stream_queue_size: int = 500,
              resolver_concurrency: int = 128,
              cache_collection: str = "extract_cache",
              extract_fn_factory: str = "tweezers",
              extract_fn_kwargs: dict = None,
              tweezer_pic_camera: str = "all",
              tweezer_pic_exclude: dict = None,
              tweezer_pic_include: dict = None,
              toss_keys: list = None,
              keep_keys: list = None,
              record_processing_time: bool = False) -> dict:
        find_kwargs = find_kwargs or {}
        extract_fn_kwargs = extract_fn_kwargs or {}
        with self._lock:
            self._progress = {
                "n_docs": 0, "producer": 0, "resolver": 0, "consumer": 0,
                "cache_writer": 0, "cache_written": 0, "cache_cached": 0,
                "done_processing": False, "error": None,
            }
        self._stream_queue = asyncio.Queue(maxsize=stream_queue_size)
        self._loading_queue_size = loading_queue_size
        self._processing_queue_size = processing_queue_size
        self._resolver_concurrency = resolver_concurrency
        self._cache_collection = cache_collection
        self._extract_fn_factory = extract_fn_factory
        self._extract_fn_kwargs = extract_fn_kwargs
        self._tweezer_pic_camera = tweezer_pic_camera
        self._tweezer_pic_exclude = tweezer_pic_exclude
        self._tweezer_pic_include = tweezer_pic_include
        self._toss_keys = toss_keys or []
        self._keep_keys = keep_keys or []
        self._record_processing_time = record_processing_time
        use_cache = (
            extract_fn_factory == "tweezers"
            and not extract_fn_kwargs.get("keep_pictures", False)
        )
        self._loop.create_task(self._run(database, doc_collection, find_kwargs, n_threads))
        bar_descriptions = {
            "producer": "exp. shots (network)",
            "resolver": "pictures (network)",
            "consumer": "processing (CPU)",
        }
        bar_postfix_keys = {}
        if use_cache:
            bar_descriptions["cache_writer"] = "cache writing (network)"
            bar_postfix_keys["cache_writer"] = {
                "written": "cache_written",
                "cached": "cache_cached",
            }
        return {
            "bar_descriptions": bar_descriptions,
            "bar_postfix_keys": bar_postfix_keys,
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

    async def _run(self, database, doc_collection, find_kwargs, n_threads):
        try:
            async with pymongo.asynchronous.mongo_client.AsyncMongoClient(
                self._mongo_ip, self._mongo_port
            ) as mongo:
                await self._load_local(
                    mongo, database, doc_collection,
                    find_kwargs=find_kwargs,
                    n_threads=n_threads,
                )
        except Exception as e:
            with self._lock:
                self._progress["error"] = str(e)
        finally:
            with self._lock:
                self._progress["done_processing"] = True
            await self._stream_queue.put(None)

    async def _load_local(self, mongo, database, doc_collection,
                           find_kwargs, n_threads):
        extract_fn_kwargs = self._extract_fn_kwargs or {}
        use_cache = (
            self._extract_fn_factory == "tweezers"
            and not extract_fn_kwargs.get("keep_pictures", False)
        )

        loop = self._loop

        link_resolver_kwargs = {
            "tweezer_pic_camera": self._tweezer_pic_camera,
            "tweezer_pic_exclude": self._tweezer_pic_exclude,
            "tweezer_pic_include": self._tweezer_pic_include,
            "use_cache": use_cache,
        }

        process_fn_kwargs = {
            "extract_fn": EXTRACT_FN_FACTORIES[self._extract_fn_factory](**extract_fn_kwargs),
            "toss_keys": self._toss_keys,
            "keep_keys": self._keep_keys,
            "record_processing_time": self._record_processing_time,
        }

        if use_cache:
            extract_code_hash, extract_kwargs_hash = compute_extract_hashes(
                extract_fn_factory=EXTRACT_FN_FACTORIES[self._extract_fn_factory],
                extract_fn_kwargs=extract_fn_kwargs,
            )
            cache_coll = mongo[database][self._cache_collection]
            cache_queue = asyncio.Queue()

            link_resolver_kwargs["extract_code_hash"] = extract_code_hash
            link_resolver_kwargs["extract_kwargs_hash"] = extract_kwargs_hash

            process_fn_kwargs["cache_sink"] = get_cache_sink(
                loop=loop,
                cache_queue=cache_queue,
                extract_code_hash=extract_code_hash,
                extract_kwargs_hash=extract_kwargs_hash,
            )

        if self._extract_fn_factory != "dummy":
            link_resolver = get_link_resolver(**link_resolver_kwargs)
        else:
            from ..link_resolvers import LinkResolverDummy
            link_resolver = LinkResolverDummy

        process_fn = get_process_fn(**process_fn_kwargs)

        if n_threads is None:
            n_threads = psutil.cpu_count(logical=False) - 1

        doc_coll = mongo[database][doc_collection]

        count_kwargs = {k: v for k, v in find_kwargs.items() if k in ["skip", "limit", "collation", "hint"]}
        n_docs = await doc_coll.count_documents(find_kwargs.get("filter", {}), **count_kwargs)

        with self._lock:
            self._progress["n_docs"] = n_docs

        loading_queue = asyncio.Queue(maxsize=self._loading_queue_size)
        processing_queue = asyncio.Queue(maxsize=self._processing_queue_size)

        async def producer():
            async with doc_coll.find(**find_kwargs) as cursor:
                async for doc in cursor:
                    await loading_queue.put(doc)
                    with self._lock:
                        self._progress["producer"] += 1
                await loading_queue.put(None)

        async def resolver():
            sem = asyncio.Semaphore(self._resolver_concurrency)
            async with link_resolver(
                mongo=mongo,
                database=database,
                doc_collection=doc_collection,
                cache_collection=self._cache_collection,
            ) as resolve:

                async def resolve_and_enqueue(doc):
                    async with sem:
                        doc_resolved = await resolve(doc)
                    await processing_queue.put(doc_resolved)
                    with self._lock:
                        self._progress["resolver"] += 1

                resolve_tasks = []

                while True:
                    doc = await loading_queue.get()
                    if doc is None:
                        break
                    resolve_tasks.append(asyncio.create_task(resolve_and_enqueue(doc)))

                await asyncio.gather(*resolve_tasks)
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
                if use_cache:
                    await cache_queue.put(None)

        tasks = [producer(), resolver(), consumer()]

        if use_cache:
            def on_doc_done(had_writes: bool) -> None:
                with self._lock:
                    self._progress["cache_writer"] += 1
                    if had_writes:
                        self._progress["cache_written"] += 1
                    else:
                        self._progress["cache_cached"] += 1
            cache_writer = get_cache_writer(
                loop = loop,
                cache_queue = cache_queue,
                cache_coll = cache_coll,
                on_doc_done = on_doc_done,
            )
            tasks.append(cache_writer())
        
        await asyncio.gather(*tasks)


def serve(
    mongo_ip: str,
    mongo_port: int,
    rpc_bind: str,
    rpc_port: int,
    stream_bind: str,
    stream_port: int,
):
    r"""Start the NAS processing server. Blocks until SIGINT/SIGTERM.

    Run from the command line::

        async-mongo-serve --mongo-ip 127.0.0.1 --rpc-port 5000
    """
    from sipyco.asyncio_tools import atexit_register_coroutine
    from sipyco.pc_rpc import Server as RPCServer

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    atexit.register(loop.close)

    service = ProcessingService(loop, mongo_ip=mongo_ip, mongo_port=mongo_port)

    rpc_server = RPCServer({"processing": service}, allow_parallel=True)
    loop.run_until_complete(rpc_server.start(rpc_bind, rpc_port))
    atexit_register_coroutine(rpc_server.stop, loop=loop)

    stream_server = loop.run_until_complete(
        asyncio.start_server(service._handle_stream, stream_bind, stream_port)
    )

    shutdown = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, shutdown.set)
    try:
        loop.run_until_complete(shutdown.wait())
    finally:
        stream_server.close()
        loop.run_until_complete(stream_server.wait_closed())


def _cli():
    parser = argparse.ArgumentParser(description="async_mongo NAS processing server")
    parser.add_argument("--mongo-ip", default="127.0.0.1", help="MongoDB host (default: 127.0.0.1)")
    parser.add_argument("--mongo-port", type=int, default=27017, help="MongoDB port (default: 27017)")
    parser.add_argument("--rpc-bind", default="0.0.0.0", help="RPC bind address (default: 0.0.0.0)")
    parser.add_argument("--rpc-port", type=int, default=5000, help="RPC port (default: 5000)")
    parser.add_argument("--stream-bind", default="0.0.0.0", help="Stream bind address (default: 0.0.0.0)")
    parser.add_argument("--stream-port", type=int, default=5001, help="Stream port (default: 5001)")
    args = parser.parse_args()
    serve(
        mongo_ip=args.mongo_ip,
        mongo_port=args.mongo_port,
        rpc_bind=args.rpc_bind,
        rpc_port=args.rpc_port,
        stream_bind=args.stream_bind,
        stream_port=args.stream_port,
    )


if __name__ == "__main__":
    _cli()
