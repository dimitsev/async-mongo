import typing
import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor

import psutil
import pymongo.asynchronous.mongo_client
from tqdm.auto import tqdm

from ..cache import compute_extract_hashes, make_cache_sink, cache_writer
from ..extract_fns import EXTRACT_FN_FACTORIES
from ..link_resolvers import get_link_resolver, normalize_link_resolver
from ..process_fns import get_process_fn


async def load_local(
    mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient,
    database: str,
    collection: str,
    cache_collection: str = "cache",
    extract_fn_factory: str = "dummy",
    extract_fn_kwargs: dict = None,
    ### user overrides ###
    link_resolver: typing.Literal["dummy"] | typing.Callable | type = None, # if provided, overrides the internally built link resolver
    process_fn: typing.Callable = None, # if provided, overrides the internally built process_fn
    ### get_process_fn arguments (ignored if `process_fn` is provided) ###
    toss_keys: list[str] = [],
    keep_keys: list[str] = [],
    record_processing_time: bool = False,
    ### get_link_resolver arguments (ignored if `link_resolver` is provided) ###
    tweezer_pic_camera: typing.Literal["all", "bottom", "top"] = "all",
    tweezer_pic_exclude: dict[str, list[int]] = None,
    tweezer_pic_include: dict[str, list[int]] = None,
    ### pipeline arguments ###
    n_semaphore_resolver: int = 128,
    n_threads_consumer: int = None,
    show_producer_progress: bool = True,
    show_resolver_progress: bool = True,
    show_consumer_progress: bool = True,
    **find_kwargs,
) -> list[dict]:
    r"""Load and process documents from MongoDB using the local standalone pipeline.

    Usage::

        async with pymongo.asynchronous.mongo_client.AsyncMongoClient(ip, port) as mongo:
            results = await load_local(mongo=mongo, database="mydb", collection="mycoll")
    """

    extract_fn_kwargs = extract_fn_kwargs or {}
    factory = EXTRACT_FN_FACTORIES[extract_fn_factory]
    extract_fn = factory(**extract_fn_kwargs)

    use_cache = (
        extract_fn_factory == "tweezers"
        and not extract_fn_kwargs.get("keep_pictures", False)
    )

    if use_cache:
        extract_code_hash, extract_kwargs_hash = compute_extract_hashes(factory, extract_fn_kwargs)
        cache_coll = mongo[database][cache_collection]
        cache_queue = asyncio.Queue()
        loop = asyncio.get_running_loop()
        cache_sink = make_cache_sink(loop, cache_queue, extract_code_hash, extract_kwargs_hash)
    else:
        extract_code_hash = ""
        extract_kwargs_hash = ""
        cache_coll = None
        cache_queue = None
        cache_sink = None

    if process_fn is None:
        process_fn = get_process_fn(
            extract_fn=extract_fn,
            toss_keys=toss_keys,
            keep_keys=keep_keys,
            record_processing_time=record_processing_time,
            cache_sink=cache_sink,
        )

    if link_resolver is not None:
        link_resolver = normalize_link_resolver(link_resolver)
    else:
        link_resolver = get_link_resolver(
            tweezer_pic_camera=tweezer_pic_camera,
            tweezer_pic_exclude=tweezer_pic_exclude,
            tweezer_pic_include=tweezer_pic_include,
            keep_pictures=extract_fn_kwargs.get("keep_pictures", False),
            extract_code_hash=extract_code_hash,
            extract_kwargs_hash=extract_kwargs_hash,
        )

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
