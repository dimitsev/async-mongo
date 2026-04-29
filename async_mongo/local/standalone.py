import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor

import pymongo
from tqdm.auto import tqdm

from ..options import Options
from ..link_resolvers import get_link_resolver, normalize_link_resolver
from ..process_fns import get_process_fn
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

    if opt.do_cache_writes:
        cache_coll = mongo[opt.database][opt.cache_collection]
        cache_queue = asyncio.Queue()
        cache_sink = get_cache_sink(loop=loop, cache_queue=cache_queue, opt=opt)

    link_resolver = normalize_link_resolver(opt.link_resolver)
    if link_resolver is None:
        link_resolver = get_link_resolver(opt)

    process_fn = opt.process_fn
    if process_fn is None:
        process_fn = get_process_fn(
            extract_fn = extract_fn_factory(**extract_fn_kwargs),
            opt = opt,
            cache_sink = cache_sink if opt.do_cache_writes else None,
        )

    doc_coll = mongo[opt.database][opt.doc_collection]

    count_kwargs = {k: v for k, v in find_kwargs.items() if k in ["skip", "limit", "collation", "hint"]}
    n_docs = await doc_coll.count_documents(find_kwargs.get("filter", {}), **count_kwargs)

    def tqdm_bar(desc: str, pos: int, enable: bool):
        return tqdm(
            total = n_docs,
            desc = desc,
            position = pos,
            leave = opt.leave_bars,
            disable = not enable,
        )

    loading_queue = asyncio.Queue(maxsize=opt.loading_queue_size)
    processing_queue = queue.Queue(maxsize=opt.processing_queue_size)

    async def producer():
        with tqdm_bar("exp. shots (network-limited)", 0, opt.show_producer_progress) as bar:
            async with doc_coll.find(**find_kwargs) as cursor:
                idx = 0
                async for doc in cursor:
                    await loading_queue.put((idx, doc))
                    bar.update(1)
                    idx += 1
                for _ in range(opt.n_semaphore_resolver):
                    await loading_queue.put((-1, None))

    async def resolver():
        with tqdm_bar("pictures (network-limited)", 1, opt.show_resolver_progress) as bar:
            async with link_resolver(mongo=mongo, opt=opt) as resolve:
                
                async def worker():
                    while True:
                        idx, doc = await loading_queue.get()
                        if doc is None:
                            break
                        doc_resolved = await resolve(doc)
                        await processing_queue.put((idx, doc_resolved))
                        bar.update(1)
                
                async with asyncio.TaskGroup() as tg:
                    for _ in range(opt.n_semaphore_resolver):
                        tg.create_task(worker())

                for _ in range(2*opt.n_threads_consumer):
                    await processing_queue.put((-1, None))

    async def consumer() -> list[dict]:
        lock = threading.Lock()
        with tqdm_bar("processing (CPU-limited)", 2, opt.show_consumer_progress) as bar:
            with ThreadPoolExecutor(max_workers=opt.n_threads_consumer) as executor:
                buffer = {}
                
                async def worker():
                    n_batch = 10
                    i = 0
                    while True:
                        idx, doc = await processing_queue.get()
                        if doc is None:
                            break
                        buffer[idx] = await loop.run_in_executor(executor, process_fn, doc)
                        i += 1
                        if i%n_batch == 0:
                            with lock:
                                bar.update(n_batch)
                    bar.update(i%n_batch)
                
                async with asyncio.TaskGroup() as tg:
                    for _ in range(2*opt.n_threads_consumer):
                        tg.create_task(worker())
                
                results = []
                for i in range(len(buffer)):
                    results.append(buffer.pop(i))
            
            if opt.do_cache_writes:
                for _ in range(opt.n_semaphore_cache_writer):
                    await cache_queue.put(None)

            return results
    
    if opt.do_cache_writes:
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
        if opt.do_cache_writes:
            tg.create_task(cacher())

    return consumer_task.result()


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
