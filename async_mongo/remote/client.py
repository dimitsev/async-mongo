import asyncio
import dataclasses
import pickle
import struct
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack

from tqdm.auto import tqdm

from ..options import Options


class MongoStreamerClient:

    def __init__(self, opt: Options = None):
        if opt is None:
            raise TypeError("`opt` is required; see `Options.m1()` or `Options.cryo()` for lab-specific defaults")
        self.opt = opt

        from sipyco.pc_rpc import AsyncioClient

        self.rpc_client = AsyncioClient()


    async def __aenter__(self):
        await self.rpc_client.connect_rpc(self.opt.host, self.opt.rpc_port, "processing")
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
        stream_reader, stream_writer = await asyncio.open_connection(opt.host, opt.stream_port)

        config = await self.rpc_client.start(
            opts = dataclasses.asdict(opt),
            extract_fn_kwargs = extract_fn_kwargs,
            find_kwargs = find_kwargs,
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
        server_prefix = f"[{opt.host}:{opt.rpc_port}] "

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
    opt: Options = None,
) -> list[dict]:
    r"""Load and process documents via the remote NAS-based pipeline.

    Usage::

        opts = Options.m1()
        results = await load_remote(
            opt = opts,
            extract_fn_kwargs = {...},
            find_kwargs = {"filter": {...}, "limit": 100},
        )
    """
    if opt is None:
        raise TypeError("`opt` is required; see `Options.m1()` or `Options.cryo()` for lab-specific defaults")

    async with MongoStreamerClient(opt=opt) as client:
        return await client.run(
            extract_fn_kwargs = extract_fn_kwargs,
            find_kwargs = find_kwargs,
        )
