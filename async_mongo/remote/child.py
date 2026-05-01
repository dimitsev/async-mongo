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

from ..options import Options
from ..link_resolvers import get_link_resolver
from ..process_fns import get_process_fn
from ..cache import generate_cache_docs


async def find_process(
    progress_array: ctypes.Array[ctypes.c_long], # dynamically generated `multiprocessing.sharedctypes.c_long_Array_5`, int64: https://docs.python.org/3/library/array.html#module-array
    local_opt: LocalOptions,
    remote_opt: RemoteOptions,
    extract_fn_kwargs: dict,
    find_kwargs: dict,
):
    extract_fn_factory = opt.resolve_runtime(extract_fn_kwargs)
    
    async with pymongo.asynchronous.mongo_client.AsyncMongoClient(remote_opt.mongo_host, local_opt.mongo_port) as mongo:

        link_resolver = get_link_resolver(opt)

        process_fn = get_process_fn(
            extract_fn = extract_fn_factory(**extract_fn_kwargs),
            opt = opt,
        )

        doc_coll = mongo[opt.database][opt.doc_collection]
        if opt.do_cache_writes:
            cache_coll = mongo[opt.database][opt.cache_collection]

        count_kwargs = {k: v for k, v in find_kwargs.items() if k in ["skip", "limit", "collation", "hint"]}
        progress_array[0] = await doc_coll.count_documents(find_kwargs.get("filter", {}), **count_kwargs)

        loading_queue = asyncio.Queue(maxsize=opt.loading_queue_size)
        processing_queue = asyncio.Queue(maxsize=opt.processing_queue_size)
        if opt.do_cache_writes:
            cache_queue = asyncio.Queue(maxsize=opt.cache_queue_size)

        async def producer():
            async with doc_coll.find(**find_kwargs) as cursor:
                idx = 0
                async for doc in cursor:
                    await loading_queue.put((idx, doc))
                    progress_array[1] += 1
                    idx += 1
                for _ in range(opt.n_workers_resolver):
                    await loading_queue.put((-1, None))

        async def resolver():
            async with link_resolver(mongo=mongo, opt=opt) as resolve:

                async def worker():
                    while True:
                        idx, doc = await loading_queue.get()
                        if doc is None:
                            break
                        doc_resolved = await resolve(doc)
                        await processing_queue.put((idx, doc_resolved))
                        progress_array[2] += 1

                async with asyncio.TaskGroup() as tg:
                    for _ in range(opt.n_workers_resolver):
                        tg.create_task(worker())

                for _ in range(opt.n_workers_consumer):
                    await processing_queue.put((-1, None))

        loop = asyncio.get_running_loop()
        if opt.do_cache_writes:
            make_cache_docs = functools.partial(generate_cache_docs, opt.extract_hash)

        async def consumer():

            with ThreadPoolExecutor(max_workers=opt.n_threads_consumer, thread_name_prefix="child-process") as process_executor:
                with ThreadPoolExecutor(max_workers=1, thread_name_prefix="child-pipe-send") as send_executor:

                    async def worker():
                        while True:
                            idx, doc = await processing_queue.get()
                            if doc is None:
                                break
                            doc_processed, extracted = await loop.run_in_executor(process_executor, process_fn, doc)
                            progress_array[3] += 1
                            if opt.do_cache_writes:
                                c_docs = make_cache_docs(extracted)
                                await cache_queue.put(c_docs)

                    async with asyncio.TaskGroup() as tg:
                        for _ in range(opt.n_workers_consumer):
                            tg.create_task(worker())

            if opt.do_cache_writes:
                for _ in range(opt.n_workers_cache_writer):
                    await cache_queue.put(None)

        if opt.do_cache_writes:
            async def cache_writer():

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
                        progress_array[4] += 1

                    if batch:
                        await cache_coll.insert_many(batch)

                async with asyncio.TaskGroup() as tg:
                    for _ in range(opt.n_workers_cache_writer):
                        tg.create_task(worker())

        async with asyncio.TaskGroup() as tg:
            tg.create_task(producer())
            tg.create_task(resolver())
            tg.create_task(consumer())
            if opt.do_cache_writes:
                tg.create_task(cache_writer())


def _child(
    progress_array: ctypes.Array[ctypes.c_long], # dynamically generated `multiprocessing.sharedctypes.c_long_Array_5`, int64: https://docs.python.org/3/library/array.html#module-array
    error_queue: multiprocessing.queues.Queue,
    opts: dict,
    extract_fn_kwargs: dict,
    find_kwargs: dict,
):
    r"""Entry point for the find-and-process subprocess. Runs in a fresh
    Python interpreter (spawn context). Owns its own asyncio loop, mongo
    connection pool and CPU thread pool. Contact with the parent is
    limited to: the pipe (`send_conn`, framed pickled docs), the shared
    progress array, and a one-shot error queue."""
    try:
        asyncio.run(find_process(
            progress_array = progress_array,
            opt = Options(**opts),
            extract_fn_kwargs = extract_fn_kwargs,
            find_kwargs = find_kwargs,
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
