import asyncio
import pickle
import struct
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack

from tqdm.auto import tqdm


class MongoStreamerClient:

    def __init__(
        self,
        server_ip: str = "10.0.0.10",
        rpc_port: int = 5000,
        stream_port: int = 5001,
        progress_interval: float = 0.5, # in seconds
    ):
        self.server_ip = server_ip
        self.rpc_port = rpc_port
        self.stream_port = stream_port
        self.progress_interval = progress_interval

        from sipyco.pc_rpc import AsyncioClient

        self.rpc_client = AsyncioClient()


    async def __aenter__(self):
        await self.rpc_client.connect_rpc(self.server_ip, self.rpc_port, "processing")
        return self


    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.rpc_client.close_rpc()


    async def run(
        self,
        database,
        doc_collection,
        find_kwargs=None,
        cache_collection="extract_cache",
        extract_fn_factory="tweezers",
        extract_fn_kwargs=None,
        tweezer_pic_camera="all",
        tweezer_pic_exclude=None,
        tweezer_pic_include=None,
        resolver_concurrency=128,
        n_threads_server=None,
        n_threads_client=1,
        loading_queue_size=0,
        processing_queue_size=1000,
        stream_queue_size=500,
    ):
        # connect stream before starting so no docs are missed
        stream_reader, stream_writer = await asyncio.open_connection(
            self.server_ip, self.stream_port,
        )

        config = await self.rpc_client.start(
            database, doc_collection,
            find_kwargs=find_kwargs or {},
            n_threads=n_threads_server,
            loading_queue_size=loading_queue_size,
            processing_queue_size=processing_queue_size,
            stream_queue_size=stream_queue_size,
            resolver_concurrency=resolver_concurrency,
            cache_collection=cache_collection,
            extract_fn_factory=extract_fn_factory,
            extract_fn_kwargs=extract_fn_kwargs or {},
            tweezer_pic_camera=tweezer_pic_camera,
            tweezer_pic_exclude=tweezer_pic_exclude,
            tweezer_pic_include=tweezer_pic_include,
        )
        bar_descriptions = config["bar_descriptions"]
        bar_postfix_keys = config.get("bar_postfix_keys", {})
        frame_header = struct.Struct(config["frame_header_format"])

        # wait for n_docs to be known
        while True:
            p = await self.rpc_client.get_progress()
            if p["n_docs"] > 0 or p["done_processing"]:
                break
            await asyncio.sleep(0.1)

        n_docs = p["n_docs"]
        doc_queue = asyncio.Queue()
        server_prefix = f"[{self.server_ip}:{self.rpc_port}] "

        with ExitStack() as stack:
            bars = {
                key: stack.enter_context(
                    tqdm(total=n_docs, desc=f"{server_prefix}{desc}", position=i)
                )
                for i, (key, desc) in enumerate(bar_descriptions.items())
            }
            transfer_bar = stack.enter_context(
                tqdm(total=n_docs, desc="[localhost] transfer (docs)", position=len(bars))
            )

            async def poller():
                while True:
                    p = await self.rpc_client.get_progress()
                    for key, bar in bars.items():
                        bar.n = p[key]
                        if key in bar_postfix_keys:
                            bar.set_postfix(
                                **{label: p[pkey] for label, pkey in bar_postfix_keys[key].items()},
                                refresh=False,
                            )
                        bar.refresh()

                    if p["error"]:
                        raise RuntimeError(f"NAS error: {p['error']}")
                    if p["done_processing"]:
                        return

                    await asyncio.sleep(self.progress_interval)

            async def receiver():
                try:
                    while True:
                        header = await stream_reader.readexactly(frame_header.size)
                        length = frame_header.unpack(header)[0]
                        data = await stream_reader.readexactly(length)
                        await doc_queue.put(data)
                except asyncio.IncompleteReadError as e:
                    if e.partial:
                        raise ConnectionError(
                            f"Server connection lost mid-frame ({len(e.partial)} trailing bytes)"
                        )
                finally:
                    await doc_queue.put(None)
                    stream_writer.close()
                    await stream_writer.wait_closed()

            async def parser():
                tqdm_lock = threading.Lock()

                def unpickle(data):
                    result = pickle.loads(data)
                    with tqdm_lock:
                        transfer_bar.update(1)
                    return result

                loop = asyncio.get_running_loop()
                futures = []
                with ThreadPoolExecutor(max_workers=n_threads_client) as executor:
                    while True:
                        data = await doc_queue.get()
                        if data is None:
                            break
                        futures.append(loop.run_in_executor(executor, unpickle, data))
                    return list(await asyncio.gather(*futures))

            _, _, results = await asyncio.gather(poller(), receiver(), parser())

        return results


async def load_remote(
    database: str,
    doc_collection: str,
    cache_collection: str = "extract_cache",
    extract_fn_factory: str = "tweezers",
    extract_fn_kwargs: dict = {},
    ### get_link_resolver arguments ###
    tweezer_pic_camera: str = "all",
    tweezer_pic_exclude: dict = None,
    tweezer_pic_include: dict = None,
    ### pipeline arguments ###
    n_semaphore_resolver: int = 128,
    n_threads_server: int = None,
    n_threads_client: int = 1,
    server_ip: str = "10.0.0.10",
    rpc_port: int = 5000,
    stream_port: int = 5001,
    **find_kwargs,
) -> list[dict]:
    r"""Load and process documents via the remote NAS-based pipeline.

    Usage::

        results = await load_remote(database="mydb", doc_collection="mycoll",
                                    server_ip="10.0.0.10")
    """
    async with MongoStreamerClient(
        server_ip=server_ip,
        rpc_port=rpc_port,
        stream_port=stream_port,
    ) as client:
        results = await client.run(
            database=database,
            doc_collection=doc_collection,
            find_kwargs=find_kwargs or None,
            cache_collection=cache_collection,
            extract_fn_factory=extract_fn_factory,
            extract_fn_kwargs=extract_fn_kwargs,
            tweezer_pic_camera=tweezer_pic_camera,
            tweezer_pic_exclude=tweezer_pic_exclude,
            tweezer_pic_include=tweezer_pic_include,
            resolver_concurrency=n_semaphore_resolver,
            n_threads_server=n_threads_server,
            n_threads_client=n_threads_client,
        )
    return results
