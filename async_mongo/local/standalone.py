import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor

import psutil
import pymongo.asynchronous.mongo_client
from tqdm.auto import tqdm

from ..cache import compute_extract_hashes, get_cache_sink, get_cache_writer
from ..extract_fns import EXTRACT_FN_FACTORIES
from ..link_resolvers import get_link_resolver, normalize_link_resolver
from ..process_fns import get_process_fn
from .options import LoadLocalOptions


async def find_and_process(
    mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient,
    extract_fn_kwargs: dict = {},
    find_kwargs: dict = {},
    opt: LoadLocalOptions = None,
) -> list[dict]:
    r"""Runs the local pipeline against an already-connected `mongo` client.
    Use `load_local` if you want the mongo client to be opened for you."""

    if opt is None:
        opt = LoadLocalOptions()

    use_cache = opt.extract_fn_factory == "tweezers" and not extract_fn_kwargs.get("keep_pictures", False)

    if callable(opt.extract_fn_factory):
        extract_fn_factory = opt.extract_fn_factory
    else:
        extract_fn_factory = EXTRACT_FN_FACTORIES[opt.extract_fn_factory]

    loop = asyncio.get_running_loop()

    link_resolver_kwargs = {
        "tweezer_pic_camera": opt.tweezer_pic_camera,
        "tweezer_pic_exclude": opt.tweezer_pic_exclude,
        "tweezer_pic_include": opt.tweezer_pic_include,
        "use_cache": use_cache,
    }

    process_fn_kwargs = {
        "extract_fn": extract_fn_factory(**extract_fn_kwargs),
        "toss_keys": opt.toss_keys,
        "keep_keys": opt.keep_keys,
        "record_processing_time": opt.record_processing_time,
    }

    if use_cache:
        extract_code_hash, extract_kwargs_hash = compute_extract_hashes(
            extract_fn_factory = extract_fn_factory,
            extract_fn_kwargs = extract_fn_kwargs,
        )
        cache_coll = mongo[opt.database][opt.cache_collection]
        cache_queue = asyncio.Queue()

        link_resolver_kwargs["extract_code_hash"] = extract_code_hash
        link_resolver_kwargs["extract_kwargs_hash"] = extract_kwargs_hash

        process_fn_kwargs["cache_sink"] = get_cache_sink(
            loop = loop,
            cache_queue = cache_queue,
            extract_code_hash = extract_code_hash,
            extract_kwargs_hash = extract_kwargs_hash,
        )

    if opt.link_resolver is None:
        link_resolver = get_link_resolver(**link_resolver_kwargs)
    else: # user override
        link_resolver = normalize_link_resolver(opt.link_resolver)

    if opt.process_fn is None:
        process_fn = get_process_fn(**process_fn_kwargs)
    else:
        process_fn = opt.process_fn

    if opt.n_threads_consumer is None:
        n_threads_consumer = psutil.cpu_count(logical=False) - 1
    else:
        n_threads_consumer = opt.n_threads_consumer

    doc_coll = mongo[opt.database][opt.doc_collection]

    count_kwargs = {k: v for k, v in find_kwargs.items() if k in ["skip", "limit", "collation", "hint"]}
    n_docs = await doc_coll.count_documents(find_kwargs.get("filter", {}), **count_kwargs)

    loading_queue = asyncio.Queue()
    processing_queue = asyncio.Queue(maxsize=1000)

    async def producer():
        with tqdm(total=n_docs, desc="exp. shots (network-limited)", position=0, leave=True, disable=not opt.show_producer_progress) as bar:
            async with doc_coll.find(**find_kwargs) as cursor:
                async for doc in cursor:
                    await loading_queue.put(doc)
                    bar.update(1)
                await loading_queue.put(None)

    async def resolver():
        sem = asyncio.Semaphore(opt.n_semaphore_resolver)

        with tqdm(total=n_docs, desc="pictures (network-limited)", position=1, leave=True, disable=not opt.show_resolver_progress) as bar:
            async with link_resolver(
                mongo = mongo,
                database = opt.database,
                doc_collection = opt.doc_collection,
                cache_collection = opt.cache_collection,
            ) as resolve:

                async def resolve_and_enqueue(doc):
                    async with sem:
                        doc_resolved = await resolve(doc)
                    await processing_queue.put(doc_resolved)
                    bar.update(1)

                resolve_tasks = []

                while True:
                    doc = await loading_queue.get()
                    if doc is None:
                        break
                    resolve_tasks.append(asyncio.create_task(resolve_and_enqueue(doc)))

                await asyncio.gather(*resolve_tasks)
                await processing_queue.put(None)

    async def consumer() -> list[dict]:
        tqdm_lock = threading.Lock()
        try:
            with tqdm(total=n_docs, desc="processing (CPU-limited)", position=2, leave=True, disable=not opt.show_consumer_progress) as bar:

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
        cache_bar = tqdm(total=n_docs, desc="cache writing (network-limited)", position=3, leave=True, unit=" docs")
        counts = {"written": 0, "cached": 0}
        def on_doc_done(had_writes: bool) -> None:
            counts["written" if had_writes else "cached"] += 1
            cache_bar.set_postfix(**counts, refresh=False)
            cache_bar.update(1)
        cache_writer = get_cache_writer(
            loop = loop,
            cache_queue = cache_queue,
            cache_coll = cache_coll,
            n_semaphore = opt.n_semaphore_cache_writer,
            on_doc_done = on_doc_done,
            on_finished = cache_bar.close,
        )
        tasks.append(cache_writer())

    return (await asyncio.gather(*tasks))[2]


async def load_local(
    extract_fn_kwargs: dict = {},
    find_kwargs: dict = {},
    opt: LoadLocalOptions = None,
) -> list[dict]:
    r"""Opens an `AsyncMongoClient` using `opt.host` / `opt.port`, then runs
    `find_and_process`."""

    if opt is None:
        opt = LoadLocalOptions()

    async with pymongo.asynchronous.mongo_client.AsyncMongoClient(opt.host, opt.port) as mongo:
        return await find_and_process(
            mongo = mongo,
            extract_fn_kwargs = extract_fn_kwargs,
            find_kwargs = find_kwargs,
            opt = opt,
        )
