import asyncio
import contextlib
import dataclasses
import pickle
import struct
import threading
from concurrent.futures import ThreadPoolExecutor

from tqdm.auto import tqdm

from ..options import Options
from ..process_fns import assert_extraction_dates_consistent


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
            progress = await self.rpc_client.get_progress(run_config["run_id"])
            if progress["n_docs"] is not None or progress["error"] is not None:
                break
            await asyncio.sleep(0.1)

        def tqdm_bar(desc: str, pos: int, enable: bool):
            return tqdm(
                total = progress["n_docs"],
                desc = desc,
                position = pos,
                leave = True,
                disable = not enable,
                # unit = " experimental shots",
            )
        
        run_id = run_config["run_id"]
        bar_postfix_keys = run_config["bar_postfix_keys"]
        frame_header = struct.Struct(run_config["frame_header_format"])
        
        doc_queue = asyncio.Queue()
        receiver_done = asyncio.Event()

        with contextlib.ExitStack() as stack:
            server_prefix = f"[{opt.rpc_host}:{opt.rpc_port}] "
            bars = {
                worker_name: stack.enter_context(tqdm_bar(f"{server_prefix}{desc}", i, enabled))
                for i, (worker_name, (desc, enabled)) in enumerate(run_config["bar_descriptions"].items())
            }
            transfer_bar = stack.enter_context(tqdm_bar("[localhost] transfer (docs)", len(bars), opt.show_transfer_progress))

            async def poller():
                while not receiver_done.is_set():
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
                    
                    try:
                        await asyncio.wait_for(receiver_done.wait(), timeout=opt.progress_interval)
                    except asyncio.TimeoutError:
                        pass

            async def receiver():
                try:
                    while True:
                        header = await stream_reader.readexactly(frame_header.size)
                        length = frame_header.unpack(header)[0]
                        doc_pickled = await stream_reader.readexactly(length)
                        await doc_queue.put(doc_pickled)
                except asyncio.IncompleteReadError as e:
                    if e.partial:
                        raise ConnectionError(f"server connection lost mid-frame ({len(e.partial)} trailing bytes)")
                finally:
                    await doc_queue.put(None)
                    stream_writer.close()
                    await stream_writer.wait_closed()
                    receiver_done.set()

            async def parser():
                tqdm_lock = threading.Lock()

                def unpickle(doc_pickled: bytes) -> dict:
                    doc = pickle.loads(doc_pickled)
                    with tqdm_lock:
                        transfer_bar.update(1)
                    return doc

                loop = asyncio.get_running_loop()

                with ThreadPoolExecutor(max_workers=opt.n_threads_client) as executor:
                
                    async def run_in_thread(doc_pickled: bytes) -> dict:
                        return await loop.run_in_executor(executor, unpickle, doc_pickled)
                    
                    tasks = []
                    async with asyncio.TaskGroup() as tg:
                        while True:
                            doc_pickled = await doc_queue.get()
                            if doc_pickled is None:
                                break
                            tasks.append(tg.create_task(run_in_thread(doc_pickled)))
                    return [t.result() for t in tasks]
            
            async with asyncio.TaskGroup() as tg:
                tg.create_task(poller())
                tg.create_task(receiver())
                parser_task = tg.create_task(parser())

            results = parser_task.result()
            assert_extraction_dates_consistent(results)
            return results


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
