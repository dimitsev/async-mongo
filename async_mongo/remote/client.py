import asyncio
import pickle
import struct
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack

from tqdm.auto import tqdm

from .options import LoadRemoteOptions


class MongoStreamerClient:

    def __init__(self, opt: LoadRemoteOptions = None):
        if opt is None:
            opt = LoadRemoteOptions()
        self.opt = opt

        from sipyco.pc_rpc import AsyncioClient

        self.rpc_client = AsyncioClient()


    async def __aenter__(self):
        await self.rpc_client.connect_rpc(self.opt.server_ip, self.opt.rpc_port, "processing")
        return self


    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.rpc_client.close_rpc()


    async def run(
        self,
        extract_fn_kwargs: dict = {},
        find_kwargs: dict = {},
    ):
        opt = self.opt

        # connect stream before starting so no docs are missed
        stream_reader, stream_writer = await asyncio.open_connection(
            opt.server_ip, opt.stream_port,
        )

        config = await self.rpc_client.start(
            host = opt.host,
            port = opt.port,
            database = opt.database,
            doc_collection = opt.doc_collection,
            cache_collection = opt.cache_collection,
            extract_fn_factory = opt.extract_fn_factory,
            extract_fn_kwargs = extract_fn_kwargs,
            find_kwargs = find_kwargs,
            tweezer_pic_camera = opt.tweezer_pic_camera,
            tweezer_pic_exclude = opt.tweezer_pic_exclude,
            tweezer_pic_include = opt.tweezer_pic_include,
            toss_keys = opt.toss_keys,
            keep_keys = opt.keep_keys,
            record_processing_time = opt.record_processing_time,
            n_semaphore_resolver = opt.n_semaphore_resolver,
            n_semaphore_cache_writer = opt.n_semaphore_cache_writer,
            n_threads_server = opt.n_threads_server,
            loading_queue_size = opt.loading_queue_size,
            processing_queue_size = opt.processing_queue_size,
            stream_queue_size = opt.stream_queue_size,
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
        server_prefix = f"[{opt.server_ip}:{opt.rpc_port}] "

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

                    await asyncio.sleep(opt.progress_interval)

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
                with ThreadPoolExecutor(max_workers=opt.n_threads_client) as executor:
                    while True:
                        data = await doc_queue.get()
                        if data is None:
                            break
                        futures.append(loop.run_in_executor(executor, unpickle, data))
                    return list(await asyncio.gather(*futures))

            _, _, results = await asyncio.gather(poller(), receiver(), parser())

        return results


async def load_remote(
    extract_fn_kwargs: dict = {},
    find_kwargs: dict = {},
    opt: LoadRemoteOptions = None,
) -> list[dict]:
    r"""Load and process documents via the remote NAS-based pipeline.

    Usage::

        opts = LoadRemoteOptions(server_ip="10.0.0.10", database="mydb",
                                 doc_collection="mycoll")
        results = await load_remote(
            opt = opts,
            extract_fn_kwargs = {...},
            find_kwargs = {"filter": {...}, "limit": 100},
        )
    """
    if opt is None:
        opt = LoadRemoteOptions()

    async with MongoStreamerClient(opt=opt) as client:
        return await client.run(
            extract_fn_kwargs = extract_fn_kwargs,
            find_kwargs = find_kwargs,
        )
