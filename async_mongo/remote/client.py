import asyncio
import contextlib
import dataclasses
import pickle
import struct
import threading
from concurrent.futures import ThreadPoolExecutor

from tqdm.auto import tqdm

from ..options import Options
from ..errors import RemoteException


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
                leave = opt.leave_bars,
                disable = not enable,
                # unit = " experimental shots",
            )
        
        run_id = run_config["run_id"]
        frame_header = struct.Struct(run_config["frame_header_format"])
        
        doc_queue = asyncio.Queue()
        receiver_done = asyncio.Event()

        with contextlib.ExitStack() as stack:
            server_prefix = f"[{opt.rpc_host}:{opt.rpc_port}] "
            server_bars = {
                worker_name: stack.enter_context(tqdm_bar(f"{server_prefix}{desc}", i, enabled))
                for i, (worker_name, (desc, enabled)) in enumerate(run_config["bar_descriptions"].items())
            }

            async def poller():

                async def poll_and_update() -> dict:
                    progress = await self.rpc_client.get_progress(run_id)
                    for worker_name, bar in server_bars.items():
                        bar.update(progress[worker_name] - bar.n)
                    return progress
                
                while not receiver_done.is_set():
                    progress = await poll_and_update()
                    if progress["error"] is not None:
                        raise RemoteException(progress["error"])
                    try:
                        await asyncio.wait_for(receiver_done.wait(), timeout=opt.progress_interval)
                    except asyncio.TimeoutError:
                        pass
                
                await poll_and_update()

            async def receiver():
                try:
                    with tqdm_bar("[localhost] receiver (docs)", len(server_bars), opt.show_receiver_progress) as bar:
                        while True:
                            header = await stream_reader.readexactly(frame_header.size)
                            idx, doc_length = frame_header.unpack(header)
                            doc_pickled = await stream_reader.readexactly(doc_length)
                            bar.update(1)
                            await doc_queue.put((idx, doc_pickled))
                except asyncio.IncompleteReadError as e:
                    if e.partial:
                        raise ConnectionError(f"server connection lost mid-frame ({len(e.partial)} trailing bytes)")
                finally:
                    for _ in range(opt.n_threads_client+1):
                        await doc_queue.put((-1, None))
                    stream_writer.close()
                    await stream_writer.wait_closed()
                    receiver_done.set()
            
            loop = asyncio.get_running_loop()

            async def parser():
                with tqdm_bar("[localhost] parser (docs)", len(server_bars)+1, opt.show_parser_progress) as bar:
                    with ThreadPoolExecutor(max_workers=opt.n_threads_client) as executor:
                        buffer = {}
                        
                        async def worker():
                            while True:
                                idx, doc_pickled = await doc_queue.get()
                                if doc_pickled is None:
                                    break
                                buffer[idx] = await loop.run_in_executor(executor, pickle.loads, doc_pickled)
                                bar.update(1)
                        
                        async with asyncio.TaskGroup() as tg:
                            for _ in range(opt.n_threads_client+1):
                                tg.create_task(worker())
                        
                        results = []
                        for i in range(len(buffer)):
                            results.append(buffer.pop(i))
                        
                        return results
            
            async with asyncio.TaskGroup() as tg:
                tg.create_task(poller())
                tg.create_task(receiver())
                parser_task = tg.create_task(parser())

            return parser_task.result()


async def load_remote(
    opt: Options,
    extract_fn_kwargs: dict,
    find_kwargs: dict,
    forbid_remote_mongo: bool = True,
) -> list[dict]:
    
    r"""server.py must be running on NAS!"""

    if forbid_remote_mongo and opt.mongo_host != "localhost":
        raise ValueError("If the RPC server is not running on the same machine as mongo, just use `load_local()`.")

    async with MongoStreamerClient(opt=opt) as client:
        return await client.run(
            extract_fn_kwargs = extract_fn_kwargs,
            find_kwargs = find_kwargs,
        )
