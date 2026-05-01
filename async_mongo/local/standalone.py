import asyncio
from concurrent.futures import ThreadPoolExecutor
import functools

import pymongo
from tqdm.auto import tqdm

from ..options import LoadingOptions
from .link_resolver import get_link_resolver, normalize_link_resolver
from ..extract_fns import EXTRACT_FN_FACTORIES
from ..process_fns import get_process_fn
from ..cache import generate_cache_docs


async def find_process_return(
    mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient,
    opt: LoadingOptions,
    extract_fn_kwargs: dict,
    find_kwargs: dict,
) -> list[dict]:

    r"""Runs the local pipeline against an already-connected `mongo` client.
    Use `load_local` if you want the mongo client to be opened for you."""

    opt.resolve_runtime(extract_fn_kwargs)
    
    link_resolver = normalize_link_resolver(opt.link_resolver)
    if link_resolver is None:
        link_resolver = get_link_resolver(opt=opt)
    
    extract_fn = opt.extract_fn
    if extract_fn is None:
        extract_fn = EXTRACT_FN_FACTORIES[opt.extract_fn_factory](**extract_fn_kwargs)
    
    process_fn = opt.process_fn
    if process_fn is None:
        process_fn = get_process_fn(extract_fn=extract_fn, opt=opt)

    doc_coll = mongo[opt.database][opt.doc_collection]
    if opt.do_cache_writes:
        cache_coll = mongo[opt.database][opt.cache_collection]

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
    processing_queue = asyncio.Queue(maxsize=opt.processing_queue_size)
    if opt.do_cache_writes:
        cache_queue = asyncio.Queue(maxsize=opt.cache_queue_size)

    async def producer():
        with tqdm_bar("exp. shots (network-limited)", 0, opt.show_producer_progress) as bar:
            async with doc_coll.find(**find_kwargs) as cursor:
                idx = 0
                async for doc in cursor:
                    await loading_queue.put((idx, doc))
                    bar.update(1)
                    idx += 1
                for _ in range(opt.n_workers_resolver):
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
                    for _ in range(opt.n_workers_resolver):
                        tg.create_task(worker())

                for _ in range(opt.n_threads_consumer+1):
                    await processing_queue.put((-1, None))

    loop = asyncio.get_running_loop()
    if opt.do_cache_writes:
        make_cache_docs = functools.partial(generate_cache_docs, opt)
    
    async def consumer() -> list[dict]:
        with tqdm_bar("processing (CPU-limited)", 2, opt.show_consumer_progress) as bar:
            with ThreadPoolExecutor(max_workers=opt.n_threads_consumer) as executor:
                buffer = {}
                
                async def worker():
                    while True:
                        idx, doc = await processing_queue.get()
                        if doc is None:
                            break
                        buffer[idx], extracted = await loop.run_in_executor(executor, process_fn, doc)
                        bar.update(1)
                        if opt.do_cache_writes:
                            c_docs = make_cache_docs(extracted)
                            await cache_queue.put(c_docs)
                
                async with asyncio.TaskGroup() as tg:
                    for _ in range(opt.n_threads_consumer+1):
                        tg.create_task(worker())
                
                results = []
                for i in range(len(buffer)):
                    results.append(buffer.pop(i))
            
            if opt.do_cache_writes:
                for _ in range(opt.n_workers_cache_writer):
                    await cache_queue.put(None)

            return results
    
    if opt.do_cache_writes:
        async def cache_writer():
            with tqdm_bar("cache writing (network-limited)", 3, opt.show_cache_writer_progress) as bar:
        
                async def worker():
                    batch = []
                    
                    while True:
                        docs = await cache_queue.get()
                        if docs is None:
                            break
                        if docs:
                            batch.extend(docs)
                            if len(batch) >= opt.cache_writer_batch_size:
                                await cache_coll.insert_many(batch)
                                batch = []
                        bar.update(1)
                    
                    if batch:
                        await cache_coll.insert_many(batch)
                    
                async with asyncio.TaskGroup() as tg:
                    for _ in range(opt.n_workers_cache_writer):
                        tg.create_task(worker())
    
    async with asyncio.TaskGroup() as tg:
        tg.create_task(producer())
        tg.create_task(resolver())
        consumer_task = tg.create_task(consumer())
        if opt.do_cache_writes:
            tg.create_task(cache_writer())

    return consumer_task.result()


async def load_local(
    opt: LoadingOptions,
    extract_fn_kwargs: dict,
    find_kwargs: dict,
    mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient = None,
) -> list[dict]:

    if mongo is None:
        async with pymongo.asynchronous.mongo_client.AsyncMongoClient(opt.mongo_host, opt.mongo_port) as mongo:
            return await find_process_return(
                mongo = mongo,
                opt = opt,
                extract_fn_kwargs = extract_fn_kwargs,
                find_kwargs = find_kwargs,
            )
    else:
        return await find_process_return(
            mongo = mongo,
            opt = opt,
            extract_fn_kwargs = extract_fn_kwargs,
            find_kwargs = find_kwargs,
        )
