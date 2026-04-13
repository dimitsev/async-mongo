import typing
import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor

import psutil
import pymongo.asynchronous.mongo_client
from tqdm.auto import tqdm

from ..cache import cache_writer
from ..link_resolvers import normalize_link_resolver


async def find_and_process(
    mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient,
    database: str,
    collection: str,
    link_resolver: typing.Literal["dummy"] | typing.Callable | type = "dummy",
    process_fn = lambda doc: doc, # callable(doc) -> doc
    use_cache: bool = False,
    cache_coll = None,
    cache_queue: asyncio.Queue = None,
    ### pipeline arguments ###
    n_semaphore_resolver: int = 128,
    n_threads_consumer: int = None,
    show_producer_progress: bool = True,
    show_resolver_progress: bool = True,
    show_consumer_progress: bool = True,
    **find_kwargs,
) -> list[dict]:

    r"""
    Wrap this function:

    async with pymongo.asynchronous.mongo_client.AsyncMongoClient(ip, port) as mongo:
        results = await find_and_process(mongo=mongo, ...)
    """

    link_resolver = normalize_link_resolver(link_resolver)

    if n_threads_consumer is None:
        n_threads_consumer = psutil.cpu_count(logical=False)-1

    coll = mongo[database][collection]

    count_kwargs = {k: v for k, v in find_kwargs.items() if k in ["skip", "limit", "collation", "hint"]}
    n_docs = await coll.count_documents(find_kwargs.get("filter", {}), **count_kwargs)

    loading_queue = asyncio.Queue()
    processing_queue = asyncio.Queue(maxsize=1000)
    loop = asyncio.get_running_loop()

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

                async def resolve_and_enqueue(doc):
                    async with sem:
                        doc_resolved = await resolve(doc)
                    await processing_queue.put(doc_resolved)
                    bar.update(1)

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

    async def consumer() -> list[dict]:
        tqdm_lock = threading.Lock()
        try:
            with tqdm(total=n_docs, desc="processing (CPU-limited)", position=2, leave=True, disable=not show_consumer_progress) as bar:

                def process_fn_tqdm(doc: dict) -> dict:
                    result = process_fn(doc)
                    with tqdm_lock:
                        bar.update(1)
                    return result

                futures = []
                with ThreadPoolExecutor(max_workers=n_threads_consumer) as executor:

                    while True:
                        doc = await processing_queue.get()
                        if doc is None:
                            break
                        futures.append(loop.run_in_executor(executor, process_fn_tqdm, doc))

                    results = list(await asyncio.gather(*futures))
            return results
        finally:
            if use_cache:
                await cache_queue.put(None)

    tasks = [producer(), resolver(), consumer()]
    if use_cache:
        tasks.append(cache_writer(cache_queue, cache_coll))
    return (await asyncio.gather(*tasks))[2]
