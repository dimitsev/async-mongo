import asyncio
import dataclasses
import pickle
import struct
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack

from tqdm.auto import tqdm

from ..options import Options


class RemoteException(Exception):
    def __init__(self, info: dict):
        self.type_name = info["type"]
        self.module = info["module"]
        self.remote_args = info["args"]
        self.attrs = info["attrs"]
        self.remote_traceback = info["traceback"]
        attrs_str = f"\nAttributes: {self.attrs}" if self.attrs else ""
        super().__init__(
            f"{self.module}.{self.type_name}({', '.join(self.remote_args)}){attrs_str}\n\n"
            f"Server traceback:\n{self.remote_traceback}"
        )


class MongoStreamerClient:

    def __init__(self, opt: Options):
        if opt.link_resolver is not None or opt.process_fn is not None:
            raise ValueError(
                "`opt.link_resolver` and `opt.process_fn` are local-only "
                "(they cannot be serialized over RPC). Unset them or use "
                "`load_local` instead."
            )
        self.opt = opt

        from sipyco.pc_rpc import AsyncioClient as RPCClient
        self.rpc_client = RPCClient()


    async def __aenter__(self):
        await self.rpc_client.connect_rpc(self.opt.rpc_host, self.opt.rpc_port, "processing")
        return self


    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.rpc_client.close_rpc()


    async def run(
        self,
        extract_fn_kwargs: dict,
        find_kwargs: dict,
    ) -> list[dict]:
        
        opt = self.opt

        run_config = await self.rpc_client.start(
            opts = dataclasses.asdict(opt),
            extract_fn_kwargs = extract_fn_kwargs,
            find_kwargs = find_kwargs,
        )

        stream_reader, stream_writer = await asyncio.open_connection(opt.rpc_host, opt.stream_port)
        stream_writer.write(run_config["run_id"].encode("ascii"))
        await stream_writer.drain()

        # wait for n_docs to be known
        while True:
            p = await self.rpc_client.get_progress(run_config["run_id"])
            if p["n_docs"] > 0 or p["done_processing"]:
                break
            await asyncio.sleep(0.1)

        n_docs = p["n_docs"]
        doc_queue = asyncio.Queue()
        server_prefix = f"[{opt.rpc_host}:{opt.rpc_port}] "
        
        run_id = run_config["run_id"]
        bar_postfix_keys = run_config["bar_postfix_keys"]
        frame_header = struct.Struct(run_config["frame_header_format"])

        def tqdm_bar(desc: str, pos: int, enable: bool):
            return tqdm(
                total = n_docs,
                desc = desc,
                position = pos,
                leave = True,
                disable = not enable,
                # unit = " experimental shots",
            )

        with ExitStack() as stack:
            bars = {
                worker_name: stack.enter_context(tqdm_bar(f"{server_prefix}{desc}", i, enabled))
                for i, (worker_name, (desc, enabled)) in enumerate(run_config["bar_descriptions"].items())
            }
            transfer_bar = stack.enter_context(tqdm_bar("[localhost] transfer (docs)", len(bars), opt.show_transfer_progress))

            async def poller():
                while True:
                    progress = await self.rpc_client.get_progress(run_id)
                    for worker_name, bar in bars.items():
                        bar.n = progress[worker_name]
                        if worker_name in bar_postfix_keys:
                            bar.set_postfix(
                                **{k: progress[k] for k in bar_postfix_keys[worker_name]},
                                refresh=False,
                            )
                        bar.refresh()

                    if progress["error"] is not None:
                        raise RemoteException(progress["error"])
                    if progress["done_processing"]:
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
                    tasks = []
                    async with asyncio.TaskGroup() as tg:
                        while True:
                            data = await doc_queue.get()
                            if data is None:
                                break
                            tasks.append(tg.create_task(loop.run_in_executor(executor, unpickle, data)))
                    return [t.result() for t in tasks]
            
            async with asyncio.TaskGroup() as tg:
                tg.create_task(poller())
                tg.create_task(receiver())
                parser_task = tg.create_task(parser())

            return parser_task.result()


async def load_remote(
    opt: Options,
    extract_fn_kwargs: dict,
    find_kwargs: dict,
) -> list[dict]:
    
    r"""server.py must be running on NAS!"""

    async with MongoStreamerClient(opt=opt) as client:
        return await client.run(
            extract_fn_kwargs = extract_fn_kwargs,
            find_kwargs = find_kwargs,
        )
