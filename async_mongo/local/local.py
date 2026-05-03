import asyncio
from concurrent.futures import ThreadPoolExecutor
import functools

import pymongo
from tqdm.auto import tqdm

from ..options import LoadingOptions, PipelineOptions, DisplayOptions
from ..link_resolvers import get_link_resolver, normalize_link_resolver
from ..extract_fns import EXTRACT_FN_FACTORIES
from ..process_fns import get_process_fn_local
from ..cache import generate_cache_docs


async def find_process_return(
    find_kwargs: dict,
    extract_fn_kwargs: dict,
    opt_load: LoadingOptions,
    opt_pipe: PipelineOptions,
    opt_disp: DisplayOptions,
    mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient,
) -> list[dict]:

    r"""Runs the local pipeline against an already-connected `mongo` client.
    Use `load_local` if you want the mongo client to be opened for you."""

    opt_load.resolve_runtime(extract_fn_kwargs)
    
    link_resolver = normalize_link_resolver(opt_load.link_resolver)
    if link_resolver is None:
        link_resolver = get_link_resolver(opt_load=opt_load)
    
    extract_fn = opt_load.extract_fn
    if extract_fn is None:
        extract_fn = EXTRACT_FN_FACTORIES[opt_load.extract_fn_factory](**extract_fn_kwargs)
    
    process_fn = opt_load.process_fn
    if process_fn is None:
        process_fn = get_process_fn_local(extract_fn=extract_fn, opt_load=opt_load)

    doc_coll = mongo[opt_load.database][opt_load.doc_collection]
    if opt_load.do_cache_writes:
        cache_coll = mongo[opt_load.database][opt_load.cache_collection]

    count_kwargs = {k: v for k, v in find_kwargs.items() if k in ["skip", "limit", "collation", "hint"]}
    n_docs = await doc_coll.count_documents(find_kwargs.get("filter", {}), **count_kwargs)

    def tqdm_bar(desc: str, pos: int, enable: bool):
        return tqdm(
            total = n_docs,
            desc = desc,
            position = pos,
            leave = opt_disp.leave_bars,
            disable = not enable,
        )

    loading_queue = asyncio.Queue(maxsize=opt_pipe.loading_queue_size)
    processing_queue = asyncio.Queue(maxsize=opt_pipe.processing_queue_size)
    if opt_load.do_cache_writes:
        cache_queue = asyncio.Queue(maxsize=opt_pipe.cache_queue_size)

    async def producer():
        with tqdm_bar("exp. shots (network-limited)", 0, opt_disp.show_producer_progress) as bar:
            async with doc_coll.find(**find_kwargs) as cursor:
                idx = 0
                async for doc in cursor:
                    await loading_queue.put((idx, doc))
                    bar.update(1)
                    idx += 1
                for _ in range(opt_pipe.n_workers_resolver):
                    await loading_queue.put((-1, None))

    async def resolver():
        with tqdm_bar("pictures (network-limited)", 1, opt_disp.show_resolver_progress) as bar:
            async with link_resolver(mongo=mongo, opt_load=opt_load) as lr:
                
                async def worker():
                    while True:
                        idx, doc = await loading_queue.get()
                        if doc is None:
                            break
                        doc_resolved = await lr.resolve_local(doc)
                        await processing_queue.put((idx, doc_resolved))
                        bar.update(1)
                
                async with asyncio.TaskGroup() as tg:
                    for _ in range(opt_pipe.n_workers_resolver):
                        tg.create_task(worker())

                for _ in range(opt_pipe.n_threads_consumer+1):
                    await processing_queue.put((-1, None))

    loop = asyncio.get_running_loop()
    if opt_load.do_cache_writes:
        make_cache_docs = functools.partial(generate_cache_docs, opt_load.extract_hash)
    
    async def consumer() -> list[dict]:
        with tqdm_bar("processing (CPU-limited)", 2, opt_disp.show_consumer_progress) as bar:
            with ThreadPoolExecutor(max_workers=opt_pipe.n_threads_consumer) as executor:
                buffer = {}
                
                async def worker():
                    while True:
                        idx, doc = await processing_queue.get()
                        if doc is None:
                            break
                        buffer[idx], extracted = await loop.run_in_executor(executor, process_fn, doc)
                        bar.update(1)
                        if opt_load.do_cache_writes:
                            c_docs = make_cache_docs(extracted)
                            await cache_queue.put(c_docs)
                
                async with asyncio.TaskGroup() as tg:
                    for _ in range(opt_pipe.n_threads_consumer+1):
                        tg.create_task(worker())
                
                results = []
                for i in range(len(buffer)):
                    results.append(buffer.pop(i))
            
            if opt_load.do_cache_writes:
                for _ in range(opt_pipe.n_workers_cache_writer):
                    await cache_queue.put(None)

            return results
    
    if opt_load.do_cache_writes:
        async def cache_writer():
            with tqdm_bar("cache writing (network-limited)", 3, opt_disp.show_cache_writer_progress) as bar:
        
                async def worker():
                    batch = []
                    
                    while True:
                        docs = await cache_queue.get()
                        if docs is None:
                            break
                        if docs:
                            batch.extend(docs)
                            if len(batch) >= opt_pipe.cache_writer_batch_size:
                                await cache_coll.insert_many(batch)
                                batch = []
                        bar.update(1)
                    
                    if batch:
                        await cache_coll.insert_many(batch)
                    
                async with asyncio.TaskGroup() as tg:
                    for _ in range(opt_pipe.n_workers_cache_writer):
                        tg.create_task(worker())
    
    async with asyncio.TaskGroup() as tg:
        tg.create_task(producer())
        tg.create_task(resolver())
        consumer_task = tg.create_task(consumer())
        if opt_load.do_cache_writes:
            tg.create_task(cache_writer())

    return consumer_task.result()


async def load_local(
    find_kwargs: dict,
    extract_fn_kwargs: dict,
    opt_load: LoadingOptions,
    opt_pipe: PipelineOptions | None = None,
    opt_disp: DisplayOptions | None = None,
    mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient = None,
) -> list[dict]:

    if opt_pipe is None:
        opt_pipe = PipelineOptions()

    if opt_disp is None:
        opt_disp = DisplayOptions()

    if mongo is None:
        async with pymongo.asynchronous.mongo_client.AsyncMongoClient(opt_load.mongo_host, opt_load.mongo_port) as mongo:
            return await find_process_return(
                find_kwargs = find_kwargs,
                extract_fn_kwargs = extract_fn_kwargs,
                opt_load = opt_load,
                opt_pipe = opt_pipe,
                opt_disp = opt_disp,
                mongo = mongo,
            )
    else:
        return await find_process_return(
            find_kwargs = find_kwargs,
            extract_fn_kwargs = extract_fn_kwargs,
            opt_load = opt_load,
            opt_pipe = opt_pipe,
            opt_disp = opt_disp,
            mongo = mongo,
        )
