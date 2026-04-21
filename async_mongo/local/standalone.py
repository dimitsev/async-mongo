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
from ..options import Options


async def find_and_process(
    mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient,
    extract_fn_kwargs: dict = {},
    find_kwargs: dict = {},
    opt: Options = None,
) -> list[dict]:
    r"""Runs the local pipeline against an already-connected `mongo` client.
    Use `load_local` if you want the mongo client to be opened for you."""

    if opt is None:
        raise TypeError("`opt` is required; see `Options.m1()` or `Options.cryo()` for lab-specific defaults")

    opt.use_cache = opt.extract_fn_factory == "tweezers" and not extract_fn_kwargs.get("keep_pictures", False)

    if not callable(opt.extract_fn_factory):
        opt.extract_fn_factory = EXTRACT_FN_FACTORIES[opt.extract_fn_factory]

    if opt.n_threads_consumer is None:
        opt.n_threads_consumer = psutil.cpu_count(logical=False) - 1

    loop = asyncio.get_running_loop()

    cache_sink = None
    if opt.use_cache:
        opt.extract_code_hash, opt.extract_kwargs_hash = compute_extract_hashes(
            extract_fn_factory = opt.extract_fn_factory,
            extract_fn_kwargs = extract_fn_kwargs,
        )
        cache_coll = mongo[opt.database][opt.cache_collection]
        cache_queue = asyncio.Queue()
        cache_sink = get_cache_sink(loop=loop, cache_queue=cache_queue, opt=opt)

    if opt.link_resolver is None:
        link_resolver = get_link_resolver(opt)
    else: # user override
        link_resolver = normalize_link_resolver(opt.link_resolver)

    if opt.process_fn is None:
        process_fn = get_process_fn(
            extract_fn = opt.extract_fn_factory(**extract_fn_kwargs),
            opt = opt,
            cache_sink = cache_sink,
        )
    else:
        process_fn = opt.process_fn

    doc_coll = mongo[opt.database][opt.doc_collection]

    count_kwargs = {k: v for k, v in find_kwargs.items() if k in ["skip", "limit", "collation", "hint"]}
    n_docs = await doc_coll.count_documents(find_kwargs.get("filter", {}), **count_kwargs)

    def tqdm_bar(desc: str, pos: int, enable: bool):
        return tqdm(
            total = n_docs,
            desc = desc,
            position = pos,
            leave = True,
            disable = not enable,
            # unit = " experimental shots",
        )

    loading_queue = asyncio.Queue(maxsize=opt.loading_queue_size)
    processing_queue = asyncio.Queue(maxsize=opt.processing_queue_size)

    async def producer():
        with tqdm_bar("exp. shots (network-limited)", 0, opt.show_producer_progress) as bar:
            async with doc_coll.find(**find_kwargs) as cursor:
                async for doc in cursor:
                    await loading_queue.put(doc)
                    bar.update(1)
                await loading_queue.put(None)

    async def resolver():
        sem = asyncio.Semaphore(opt.n_semaphore_resolver)

        with tqdm_bar("pictures (network-limited)", 1, opt.show_resolver_progress) as bar:
            async with link_resolver(mongo=mongo, opt=opt) as resolve:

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
            with tqdm_bar("processing (CPU-limited)", 2, opt.show_consumer_progress) as bar:

                def process_fn_tqdm(doc: dict) -> dict:
                    result = process_fn(doc)
                    with tqdm_lock:
                        bar.update(1)
                    return result

                futures = []
                with ThreadPoolExecutor(max_workers=opt.n_threads_consumer) as executor:
                    while True:
                        doc = await processing_queue.get()
                        if doc is None:
                            break
                        futures.append(loop.run_in_executor(executor, process_fn_tqdm, doc))
                    results = list(await asyncio.gather(*futures))

            return results
        finally:
            if opt.use_cache:
                await cache_queue.put(None)

    tasks = [producer(), resolver(), consumer()]

    if opt.use_cache:
        cache_bar = tqdm_bar("cache writing (network-limited)", 3, opt.show_cache_writer_progress)
        counts = {"written": 0, "cached": 0}
        def on_doc_done(had_writes: bool) -> None:
            counts["written" if had_writes else "cached"] += 1
            cache_bar.set_postfix(**counts, refresh=False)
            cache_bar.update(1)
        cache_writer = get_cache_writer(
            loop = loop,
            cache_queue = cache_queue,
            cache_coll = cache_coll,
            opt = opt,
            on_doc_done = on_doc_done,
            on_finished = cache_bar.close,
        )
        tasks.append(cache_writer())

    return (await asyncio.gather(*tasks))[2]


async def load_local(
    extract_fn_kwargs: dict = {},
    find_kwargs: dict = {},
    opt: Options = None,
) -> list[dict]:
    r"""Opens an `AsyncMongoClient` using `opt.host` / `opt.port`, then runs
    `find_and_process`."""

    if opt is None:
        raise TypeError("`opt` is required; see `Options.m1()` or `Options.cryo()` for lab-specific defaults")

    async with pymongo.asynchronous.mongo_client.AsyncMongoClient(opt.host, opt.port) as mongo:
        return await find_and_process(
            mongo = mongo,
            extract_fn_kwargs = extract_fn_kwargs,
            find_kwargs = find_kwargs,
            opt = opt,
        )
