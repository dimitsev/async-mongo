import typing
import asyncio
import argparse
import atexit
import signal

import pymongo.asynchronous.mongo_client

from .extract_fns import EXTRACT_FN_FACTORIES
from .link_resolvers import get_link_resolver, normalize_link_resolver
from .process_fns import get_process_fn
from .cache import compute_extract_hashes, make_cache_sink
from .local.standalone import find_and_process
from .remote.client import MongoStreamerClient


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
    elif extract_fn_factory != "dummy":
        link_resolver = get_link_resolver(
            tweezer_pic_camera=tweezer_pic_camera,
            tweezer_pic_exclude=tweezer_pic_exclude,
            tweezer_pic_include=tweezer_pic_include,
            keep_pictures=extract_fn_kwargs.get("keep_pictures", False),
            extract_code_hash=extract_code_hash,
            extract_kwargs_hash=extract_kwargs_hash,
        )
    else:
        link_resolver = "dummy"

    return await find_and_process(
        mongo=mongo,
        database=database,
        collection=collection,
        link_resolver=link_resolver,
        process_fn=process_fn,
        use_cache=use_cache,
        cache_coll=cache_coll,
        cache_queue=cache_queue,
        n_semaphore_resolver=n_semaphore_resolver,
        n_threads_consumer=n_threads_consumer,
        show_producer_progress=show_producer_progress,
        show_resolver_progress=show_resolver_progress,
        show_consumer_progress=show_consumer_progress,
        **find_kwargs,
    )


async def load_remote(
    database: str,
    collection: str,
    extract_fn_factory: str = "dummy",
    extract_fn_kwargs: dict = None,
    server_ip: str = "10.0.0.10",
    rpc_port: int = 5000,
    stream_port: int = 5001,
    n_semaphore_resolver: int = 128,
    n_threads_server: int = None,
    n_threads_client: int = 1,
    **find_kwargs,
) -> list[dict]:
    r"""Load and process documents via the remote NAS-based pipeline.

    Usage::

        results = await load_remote(database="mydb", collection="mycoll",
                                    server_ip="10.0.0.10")
    """
    async with MongoStreamerClient(
        server_ip=server_ip,
        rpc_port=rpc_port,
        stream_port=stream_port,
    ) as client:
        results = await client.run(
            database=database,
            collection=collection,
            find_kwargs=find_kwargs or None,
            extract_fn_factory=extract_fn_factory,
            extract_fn_kwargs=extract_fn_kwargs,
            resolver_concurrency=n_semaphore_resolver,
            n_threads_server=n_threads_server,
            n_threads_client=n_threads_client,
        )
    return results


def serve(
    mongo_ip: str,
    mongo_port: int,
    rpc_bind: str,
    rpc_port: int,
    stream_bind: str,
    stream_port: int,
):
    r"""Start the NAS processing server. Blocks until SIGINT/SIGTERM.

    Run from the command line::

        python -m async_mongo.main --mongo-ip 127.0.0.1 --rpc-port 5000
    """
    from sipyco.asyncio_tools import atexit_register_coroutine
    from sipyco.pc_rpc import Server as RPCServer
    from .remote.server import ProcessingService

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    atexit.register(loop.close)

    service = ProcessingService(loop, mongo_ip=mongo_ip, mongo_port=mongo_port)

    rpc_server = RPCServer({"processing": service}, allow_parallel=True)
    loop.run_until_complete(rpc_server.start(rpc_bind, rpc_port))
    atexit_register_coroutine(rpc_server.stop, loop=loop)

    stream_server = loop.run_until_complete(
        asyncio.start_server(service._handle_stream, stream_bind, stream_port)
    )

    shutdown = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, shutdown.set)
    try:
        loop.run_until_complete(shutdown.wait())
    finally:
        stream_server.close()
        loop.run_until_complete(stream_server.wait_closed())


def _cli():
    parser = argparse.ArgumentParser(description="async_mongo NAS processing server")
    parser.add_argument("--mongo-ip", default="127.0.0.1", help="MongoDB host (default: 127.0.0.1)")
    parser.add_argument("--mongo-port", type=int, default=27017, help="MongoDB port (default: 27017)")
    parser.add_argument("--rpc-bind", default="0.0.0.0", help="RPC bind address (default: 0.0.0.0)")
    parser.add_argument("--rpc-port", type=int, default=5000, help="RPC port (default: 5000)")
    parser.add_argument("--stream-bind", default="0.0.0.0", help="Stream bind address (default: 0.0.0.0)")
    parser.add_argument("--stream-port", type=int, default=5001, help="Stream port (default: 5001)")
    args = parser.parse_args()
    serve(
        mongo_ip=args.mongo_ip,
        mongo_port=args.mongo_port,
        rpc_bind=args.rpc_bind,
        rpc_port=args.rpc_port,
        stream_bind=args.stream_bind,
        stream_port=args.stream_port,
    )


if __name__ == "__main__":
    _cli()
