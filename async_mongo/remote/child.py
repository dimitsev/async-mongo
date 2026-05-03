import asyncio
from concurrent.futures import ThreadPoolExecutor
import ctypes
import functools
import multiprocessing.connection
import multiprocessing.queues
import pickle
import struct
import traceback

import pymongo

from ..options import LoadingOptions
from ..link_resolvers import get_link_resolver
from ..extract_fns import EXTRACT_FN_FACTORIES
from ..process_fns import get_process_fn
from ..cache import generate_cache_docs


async def find_process(
    progress_array: ctypes.Array[ctypes.c_long], # dynamically generated `multiprocessing.sharedctypes.c_long_Array_5`, int64: https://docs.python.org/3/library/array.html#module-array
    find_kwargs: dict,
    extract_fn_kwargs: dict,
    opt_load: LoadingOptions,
    opt_pipe: PipelineOptions,
):
    opt_load.resolve_runtime(extract_fn_kwargs)

    link_resolver = get_link_resolver(opt_load=opt_load)

    extract_fn = EXTRACT_FN_FACTORIES[opt_load.extract_fn_factory](**extract_fn_kwargs)

    process_fn = get_process_fn(extract_fn=extract_fn, opt_load=opt_load)
    
    async with pymongo.asynchronous.mongo_client.AsyncMongoClient(opt_load.mongo_host, opt_load.mongo_port) as mongo:

        doc_coll = mongo[opt_load.database][opt_load.doc_collection]
        cache_coll = mongo[opt_load.database][opt_load.cache_collection]
        
        count_kwargs = {k: v for k, v in find_kwargs.items() if k in ["skip", "limit", "collation", "hint"]}
        progress_array[0] = await doc_coll.count_documents(find_kwargs.get("filter", {}), **count_kwargs)

        loading_queue = asyncio.Queue(maxsize=opt_pipe.loading_queue_size)
        processing_queue = asyncio.Queue(maxsize=opt_pipe.processing_queue_size)
        cache_queue = asyncio.Queue(maxsize=opt_pipe.cache_queue_size)

        async def producer():
            async with doc_coll.find(**find_kwargs) as cursor:
                async for doc in cursor:
                    await loading_queue.put(doc)
                    progress_array[1] += 1
                for _ in range(opt_pipe.n_workers_resolver):
                    await loading_queue.put(None)

        async def resolver():
            async with link_resolver(mongo=mongo, opt_load=opt_load) as lr:

                async def worker():
                    while True:
                        doc = await loading_queue.get()
                        if doc is None:
                            break
                        doc_resolved = await lr.resolve_server(doc)
                        await processing_queue.put(doc_resolved)
                        progress_array[2] += 1

                async with asyncio.TaskGroup() as tg:
                    for _ in range(opt_pipe.n_workers_resolver):
                        tg.create_task(worker())

                for _ in range(opt_pipe.n_workers_consumer):
                    await processing_queue.put(None)

        loop = asyncio.get_running_loop()
        make_cache_docs = functools.partial(generate_cache_docs, opt_load.extract_hash)

        async def consumer():
            with ThreadPoolExecutor(max_workers=opt_pipe.n_threads_consumer, thread_name_prefix="child-process") as executor:
                
                async def worker():
                    while True:
                        doc = await processing_queue.get()
                        if doc is None:
                            break
                        doc_processed, extracted = await loop.run_in_executor(executor, process_fn, doc)
                        progress_array[3] += 1
                        c_docs = make_cache_docs(extracted)
                        await cache_queue.put(c_docs)
                
                async with asyncio.TaskGroup() as tg:
                    for _ in range(opt_pipe.n_workers_consumer):
                        tg.create_task(worker())
            
            for _ in range(opt_pipe.n_workers_cache_writer):
                await cache_queue.put(None)

        async def cache_writer():

            # async def worker():
            #     batch = []

            #     while True:
            #         docs = await cache_queue.get()
            #         if docs is None:
            #             break
            #         if docs:
            #             batch.extend(docs)
            #             if len(batch) >= opt_pipe.cache_writer_batch_size:
            #                 await cache_coll.insert_many(batch)
            #                 batch = []
            #         progress_array[4] += 1

            #     if batch:
            #         await cache_coll.insert_many(batch)

            async def worker():
                while True:
                    docs = await cache_queue.get()
                    if docs is None:
                        break
                    if docs:
                        await cache_coll.insert_many(docs)
                    progress_array[4] += 1

            async with asyncio.TaskGroup() as tg:
                for _ in range(opt_pipe.n_workers_cache_writer):
                    tg.create_task(worker())

        async with asyncio.TaskGroup() as tg:
            tg.create_task(producer())
            tg.create_task(resolver())
            tg.create_task(consumer())
            tg.create_task(cache_writer())


def _child(
    error_queue: multiprocessing.queues.Queue,
    progress_array: ctypes.Array[ctypes.c_long], # dynamically generated `multiprocessing.sharedctypes.c_long_Array_5`, int64: https://docs.python.org/3/library/array.html#module-array
    find_kwargs: dict,
    extract_fn_kwargs: dict,
    opts_load: dict,
    opts_pipe: dict,
):
    r"""Entry point for the find-and-process subprocess. Runs in a fresh
    Python interpreter (spawn context). Owns its own asyncio loop, mongo
    connection pool and CPU thread pool. Contact with the parent is
    limited to: the pipe (`send_conn`, framed pickled docs), the shared
    progress array, and a one-shot error queue."""
    try:
        asyncio.run(find_process(
            progress_array = progress_array,
            find_kwargs = find_kwargs,
            extract_fn_kwargs = extract_fn_kwargs,
            opt_load = LoadingOptions(**opts_load),
            opt_pipe = PipelineOptions(**opts_pipe),
        ))
    except Exception as e:
        try:
            error_queue.put_nowait({
                "type": type(e).__name__,
                "module": type(e).__module__,
                "args": [repr(a) for a in e.args],
                "attrs": {k: repr(v) for k, v in vars(e).items()},
                "traceback": "".join(traceback.format_exception(e)),
            })
        except Exception:
            pass
