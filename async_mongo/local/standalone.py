import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor

import pymongo.asynchronous.mongo_client
from tqdm.auto import tqdm

from ..options import Options
from ..link_resolvers import get_link_resolver, normalize_link_resolver
from ..process_fns import get_process_fn, _noop_extract_fn, assert_extraction_dates_consistent
from ..cache import get_cache_sink, get_cache_writer


async def find_and_process(
    mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient,
    opt: Options,
    extract_fn_kwargs: dict,
    find_kwargs: dict,
) -> list[dict]:

    r"""Runs the local pipeline against an already-connected `mongo` client.
    Use `load_local` if you want the mongo client to be opened for you."""

    extract_fn_factory = opt.resolve_runtime(extract_fn_kwargs)

    loop = asyncio.get_running_loop()

    do_cache_writes = opt.use_cache and not opt.cache_lookup_latest

    if do_cache_writes:
        cache_coll = mongo[opt.database][opt.cache_collection]
        cache_queue = asyncio.Queue()
        cache_sink = get_cache_sink(loop=loop, cache_queue=cache_queue, opt=opt)

    link_resolver = normalize_link_resolver(opt.link_resolver)
    if link_resolver is None:
        link_resolver = get_link_resolver(opt)

    process_fn = opt.process_fn
    if process_fn is None:
        if opt.cache_lookup_latest:
            extract_fn = _noop_extract_fn
        else:
            extract_fn = extract_fn_factory(**extract_fn_kwargs)
        process_fn = get_process_fn(
            extract_fn = extract_fn,
            opt = opt,
            cache_sink = cache_sink if do_cache_writes else None,
        )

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

                async def resolve_and_enqueue(doc: dict):
                    async with sem:
                        doc_resolved = await resolve(doc)
                    await processing_queue.put(doc_resolved)
                    bar.update(1)
                
                async with asyncio.TaskGroup() as tg:
                    while True:
                        doc = await loading_queue.get()
                        if doc is None:
                            break
                        tg.create_task(resolve_and_enqueue(doc))
                
                await processing_queue.put(None)

    async def consumer() -> list[dict]:
        tqdm_lock = threading.Lock()
        with tqdm_bar("processing (CPU-limited)", 2, opt.show_consumer_progress) as bar:

            def process_fn_tqdm(doc: dict) -> dict:
                doc_processed = process_fn(doc)
                with tqdm_lock:
                    bar.update(1)
                return doc_processed

            with ThreadPoolExecutor(max_workers=opt.n_threads_consumer) as executor:
                
                async def run_in_thread(doc: dict) -> dict:
                    return await loop.run_in_executor(executor, process_fn_tqdm, doc)

                tasks = []
                async with asyncio.TaskGroup() as tg:
                    while True:
                        doc = await processing_queue.get()
                        if doc is None:
                            break
                        tasks.append(tg.create_task(run_in_thread(doc)))
                results = [t.result() for t in tasks]
        
            if do_cache_writes:
                await cache_queue.put(None)

            return results
    
    if do_cache_writes:
        async def cacher():
            with tqdm_bar("cache writing (network-limited)", 3, opt.show_cache_writer_progress) as bar:
                counts = {"newly_written": 0, "already_present": 0}
                def on_batch_done(had_writes: list[bool]):
                    n_total = len(had_writes)
                    n_new = sum(had_writes)
                    counts["newly_written"] += n_new
                    counts["already_present"] += n_total-n_new
                    bar.set_postfix(**counts, refresh=False)
                    bar.update(n_total)
                cache_writer = get_cache_writer(
                    loop = loop,
                    cache_queue = cache_queue,
                    cache_coll = cache_coll,
                    opt = opt,
                    on_batch_done = on_batch_done,
                )
                await cache_writer()
    
    async with asyncio.TaskGroup() as tg:
        tg.create_task(producer())
        tg.create_task(resolver())
        consumer_task = tg.create_task(consumer())
        if do_cache_writes:
            tg.create_task(cacher())

    results = consumer_task.result()
    assert_extraction_dates_consistent(results)
    return results


async def load_local(
    opt: Options,
    extract_fn_kwargs: dict,
    find_kwargs: dict,
    mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient = None,
) -> list[dict]:

    if mongo is None:
        async with pymongo.asynchronous.mongo_client.AsyncMongoClient(opt.mongo_host, opt.mongo_port) as mongo:
            return await find_and_process(
                mongo = mongo,
                opt = opt,
                extract_fn_kwargs = extract_fn_kwargs,
                find_kwargs = find_kwargs,
            )
    else:
        return await find_and_process(
            mongo = mongo,
            opt = opt,
            extract_fn_kwargs = extract_fn_kwargs,
            find_kwargs = find_kwargs,
        )
