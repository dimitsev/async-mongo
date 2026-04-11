import typing
import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor

import psutil
import pymongo.asynchronous.mongo_client
from tqdm.auto import tqdm


class _dummy_LinkResolver:
    
    r"""This class is just a dummy. Write your own in `link_resolvers.py`!"""
    
    def __init__(
        self,
        mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient, # is handled externally; no need to close
        database: str,
        collection: str,
    ):
        pass # instantiate mongo objects here, such as `self.db = mongo[database]`; no need to clean them up
    
    async def __aenter__(self):
        return self # open other connections here
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        pass # close other connections here
    
    async def __call__(self, doc: dict) -> dict:
        return doc # resolve links inside `doc`, such as ObjectIds


def _dummy_process_fn(doc: dict) -> dict:
    
    r"""This function is just a dummy. Write your own in `process_fns.py`!"""
    
    return doc # optimize this function to hold python's GIL as little as possible


CACHE_BATCH_SIZE = 100
CACHE_BATCH_TIMEOUT = 0.5 # seconds


async def find_and_process(
    mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient, # open mongo async connection
    database: str,
    collection: str,
    link_resolver: str|type = "dummy",
    process_fn: str|typing.Callable = "dummy",
    process_fn_factory: typing.Callable = None, # optional: (cache_sink) -> process_fn; used when caching extract_fn output
    n_semaphore_resolver: int = 128, # maximum number of concurrent network fetches by `link_resolver`
    n_threads_consumer: int = None, # number of child threads that will execute `process_fn(doc)`
    show_producer_progress: bool = True,
    show_resolver_progress: bool = True,
    show_consumer_progress: bool = True,
    **find_kwargs, # see documentation of `pymongo.collection.Collection.find()`
) -> list[dict]:
    
    r"""
    Wrap this function:
    
    async with pymongo.asynchronous.mongo_client.AsyncMongoClient(ip, port) as mongo:
        results = await find_and_process(mongo=mongo, ...)
    """
    
    if n_threads_consumer is None:
        n_threads_consumer = psutil.cpu_count(logical=False)-1 # leave one physical core free for the main thread
    
    coll = mongo[database][collection]
    cache_coll = mongo[database]["cache"]

    # Logically, `pymongo.collection.Collection.count_documents()`
    # should accept the same kwargs as `.find()`, but it doesn't.
    # Check the documentation for updates, once in a while.
    count_kwargs = {k: v for k, v in find_kwargs.items() if k in ["skip", "limit", "collation", "hint"]}
    n_docs = await coll.count_documents(find_kwargs.get("filter", {}), **count_kwargs)

    loading_queue = asyncio.Queue() # experiment shot docs are small, so we can load all of them at once
    processing_queue = asyncio.Queue(maxsize=1000) # pictures are large, so we never keep more than `maxsize` in memory
    cache_queue = asyncio.Queue() # unbounded: cache entries are small and threads must never block on the handoff
    loop = asyncio.get_running_loop()

    def cache_sink(entry: dict) -> None:
        # fire-and-forget: consumer threads never block on cache writes
        loop.call_soon_threadsafe(cache_queue.put_nowait, entry)

    if process_fn_factory is not None:
        process_fn = process_fn_factory(cache_sink)
    # Note: `asyncio.Queue().get()` and `asyncio.Queue().put()` do not serialize objects
    #        they only copy references (pointers) around, so they are lightning fast
    
    async def producer():
        with tqdm(total=n_docs, desc="exp. shots (network-limited)", position=0, leave=True, disable=not show_producer_progress) as bar:
            async with coll.find(**find_kwargs) as cursor:
                async for doc in cursor:
                    await loading_queue.put(doc)
                    bar.update(1)
                await loading_queue.put(None)
    
    async def resolver():
        sem = asyncio.Semaphore(n_semaphore_resolver)
        
        with tqdm(total=n_docs, desc="pictures (network-limited)", position=1, leave=True, disable=not show_resolver_progress) as bar:
            async with link_resolver(mongo, database, collection) as resolve:
                pending = set()
                
                async def resolve_and_enqueue(doc):
                    async with sem:
                        doc_resolved = await resolve(doc)
                    await processing_queue.put(doc_resolved)
                    bar.update(1)
                
                while True:
                    doc = await loading_queue.get()
                    if doc is None:
                        break
                    task = asyncio.create_task(resolve_and_enqueue(doc))
                    pending.add(task)
                    task.add_done_callback(pending.discard)
                
                await asyncio.gather(*pending)
                await processing_queue.put(None)
    
    async def consumer() -> list[dict]:
        tqdm_lock = threading.Lock()
        try:
            with tqdm(total=n_docs, desc="processing (CPU-limited)", position=2, leave=True, disable=not show_consumer_progress) as bar:

                def process_fn_tqdm(doc: dict) -> dict:
                    result = process_fn(doc)
                    # as long as `process_fn(doc)` holds python's GIL, `producer` and `resolver` stand still
                    with tqdm_lock:
                        bar.update(1)
                    return result

                futures = []
                with ThreadPoolExecutor(max_workers=n_threads_consumer) as executor:

                    while True:
                        doc = await processing_queue.get() # keeps control if queue contains at least 1 item
                        if doc is None:
                            break
                        futures.append(loop.run_in_executor(executor, process_fn_tqdm, doc))
                        # `process_fn_tqdm(doc)` starts running as soon as a thread becomes available;
                        # scheduling via `loop.run_in_executor()` takes approx. 20 us and is
                        # completely independent of the size or complexity of `process_fn`

                    results = list(await asyncio.gather(*futures)) # must be inside `executor` context
            return results
        finally:
            # always signal cache_writer so it cannot hang if the consumer raises
            await cache_queue.put(None)

    async def cache_writer() -> None:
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

    return (await asyncio.gather(producer(), resolver(), consumer(), cache_writer()))[2]
