import asyncio
from concurrent.futures import ThreadPoolExecutor
import ctypes
import functools
import multiprocessing.connection
import multiprocessing.queues
import pickle
import struct
import traceback
import typing

import pymongo

from ..options import Options
from ..link_resolvers import get_link_resolver
from ..process_fns import get_process_fn
from ..cache import generate_cache_docs


FRAME_HEADER_FORMAT = "!II" # uint32, uint32 (8 bytes)
FRAME_HEADER = struct.Struct(FRAME_HEADER_FORMAT)


async def _find_and_process(
    send_conn: multiprocessing.connection.Connection,
    progress_array: ctypes.Array[ctypes.c_long], # dynamically generated `multiprocessing.sharedctypes.c_long_Array_5`, int64: https://docs.python.org/3/library/array.html#module-array
    opt: Options,
    extract_fn_kwargs: dict,
    find_kwargs: dict,
    extract_fn_factory: typing.Callable,
):
    async with pymongo.asynchronous.mongo_client.AsyncMongoClient(opt.mongo_host, opt.mongo_port) as mongo:

        link_resolver = get_link_resolver(opt)

        process_fn = get_process_fn(
            extract_fn = extract_fn_factory(**extract_fn_kwargs),
            opt = opt,
        )

        doc_coll = mongo[opt.database][opt.doc_collection]
        if opt.do_cache_writes:
            cache_coll = mongo[opt.database][opt.cache_collection]

        count_kwargs = {k: v for k, v in find_kwargs.items() if k in ["skip", "limit", "collation", "hint"]}
        n_docs = await doc_coll.count_documents(find_kwargs.get("filter", {}), **count_kwargs)
        progress_array[0] = n_docs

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
            make_cache_docs = functools.partial(generate_cache_docs, opt)

        async def consumer():

            def process_and_pickle(doc: dict) -> tuple[bytes, dict]:
                doc_processed, extracted = process_fn(doc)
                return pickle.dumps(doc_processed), extracted

            with ThreadPoolExecutor(max_workers=opt.n_threads_consumer, thread_name_prefix="child-process") as process_executor:
                with ThreadPoolExecutor(max_workers=1, thread_name_prefix="child-pipe-send") as send_executor:

                    async def worker():
                        while True:
                            idx, doc = await processing_queue.get()
                            if doc is None:
                                break
                            doc_pickled, extracted = await loop.run_in_executor(process_executor, process_and_pickle, doc)
                            frame = bytearray()
                            frame.extend(FRAME_HEADER.pack(idx, len(doc_pickled)))
                            frame.extend(doc_pickled)
                            # serialise pipe writes through one thread; send_bytes blocks on a full pipe
                            await loop.run_in_executor(send_executor, send_conn.send_bytes, frame)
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
    send_conn: multiprocessing.connection.Connection,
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
        opt = Options(**opts)
        extract_fn_factory = opt.resolve_runtime(extract_fn_kwargs)
        asyncio.run(_find_and_process(
            send_conn = send_conn,
            progress_array = progress_array,
            opt = opt,
            extract_fn_kwargs = extract_fn_kwargs,
            find_kwargs = find_kwargs,
            extract_fn_factory = extract_fn_factory,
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
    finally:
        try:
            send_conn.close()
        except Exception:
            pass
