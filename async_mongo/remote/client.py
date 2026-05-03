import asyncio
import contextlib
import dataclasses

from tqdm.auto import tqdm

from .options import LoadingOptions, PipelineOptions, ClientOptions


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


def enforce_server_rules(
    find_kwargs: dict,
    extract_fn_kwargs: dict,
    opt_load: LoadingOptions, # on server!
):
    find_kwargs["projection"] = {"_id": False, "pictures": True, "picture_keys": True}
    
    if "rois" not in extract_fn_kwargs:
        raise ValueError("`load_remote()` cannot run without `extract_fn_kwargs[\"rois\"]`. Use `load_local()`.")

    if opt_load.link_resolver is not None:
        raise ValueError("`load_remote()` cannot serialize `opt_load.link_resolver` over RPC. Use `load_local()`.")

    if opt_load.extract_fn is not None:
        raise ValueError("`load_remote()` cannot serialize `opt_load.extract_fn` over RPC. Use `load_local()`.")

    if opt_load.process_fn is not None:
        raise ValueError("`load_remote()` cannot serialize `opt_load.process_fn` over RPC. Use `load_local()`.")

    allowed_extract_fns = ["tweezers"]

    if opt_load.extract_fn_factory not in allowed_extract_fns:
        raise ValueError(f"`load_remote()` supports only `opt_load.extract_fn_factory in {allowed_extract_fns}`. Use `load_local()`.")

    if opt_load.keep_pictures:
        raise ValueError(f"`load_remote()` does not support `opt_load.keep_pictures=True`. Use `load_local()`.")

    return find_kwargs


class MongoStreamerClient:

    def __init__(self, opt_client: ClientOptions):
        self.opt_client = opt_client

        from sipyco.pc_rpc import AsyncioClient

        self.rpc_client = AsyncioClient()


    async def __aenter__(self):
        await self.rpc_client.connect_rpc(
            host = self.opt_client.rpc_host,
            port = self.opt_client.rpc_port,
        )
        return self


    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.rpc_client.close_rpc()


    async def run(
        self,
        find_kwargs: dict,
        extract_fn_kwargs: dict,
        opt_load: LoadingOptions,
        opt_pipe_server: PipelineOptions | None,
        opt_disp_server: DisplayOptions,
    ) -> list[dict]:

        opt_client = self.opt_client

        find_kwargs = enforce_server_rules(
            find_kwargs = find_kwargs,
            extract_fn_kwargs = extract_fn_kwargs,
            opt_load = opt_load,
        )

        run_id = await self.rpc_client.start(
            find_kwargs = find_kwargs,
            extract_fn_kwargs = extract_fn_kwargs,
            opts_load = dataclasses.asdict(opt_load),
            opts_pipe = {} if opt_pipe_server is None else dataclasses.asdict(opt_pipe_server),
        )

        # wait for n_docs to be known
        while True:
            progress = await self.rpc_client.get_progress(run_id)
            if progress["n_docs"] >= 0 or progress["error"] is not None:
                break
            await asyncio.sleep(0.1)

        def tqdm_bar(desc: str, pos: int, enable: bool):
            return tqdm(
                total = progress["n_docs"],
                desc = desc,
                position = pos,
                leave = opt_disp_server.leave_bars,
                disable = not enable,
            )
        
        bar_configs = {
            "exp. shots (network)": opt_disp_server.show_producer_progress,
            "pictures (network)": opt_disp_server.show_resolver_progress,
            "processing (CPU)": opt_disp_server.show_consumer_progress,
            "cache writing (network)": opt_disp_server.show_cache_writer_progress,
        }

        with contextlib.ExitStack() as stack:

            prefix = f"[{opt_client.rpc_host}:{opt_client.rpc_port}] "
            
            server_bars = {
                i: stack.enter_context(tqdm_bar(prefix+desc, i, enabled))
                for i, (desc, enabled) in enumerate(bar_configs.items())
            }

            async def poller():
                while True:
                    progress = await self.rpc_client.get_progress(run_id)
                    for i, bar in server_bars.items():
                        bar.update(progress["n_done"][i] - bar.n)
                    if progress["error"] is not None:
                        raise RemoteException(progress["error"])
                    if progress["done"]:
                        break
                    await asyncio.sleep(opt_client.progress_interval)
            
            async with asyncio.TaskGroup() as tg:
                tg.create_task(poller())


async def process_remote(
    find_kwargs: dict,
    extract_fn_kwargs: dict,
    opt_load: LoadingOptions,
    opt_client: ClientOptions,
    opt_pipe_server: PipelineOptions | None = None, # default values are chosen by server
    opt_disp_server: DisplayOptions | None = None,
    forbid_remote_mongo: bool = True,
):
    r"""`rpc_server.py` must be running on NAS."""

    if forbid_remote_mongo and opt_load.mongo_host != "localhost":
        raise ValueError("If the RPC server is not running on the same machine as mongo, just use `load_local()`.")

    if opt_disp_server is None:
        opt_disp_server = DisplayOptions()

    async with MongoStreamerClient(opt_client=opt_client) as client:
        return await client.run(
            find_kwargs = find_kwargs,
            extract_fn_kwargs = extract_fn_kwargs,
            opt_load = opt_load,
            opt_pipe_server = opt_pipe_server,
            opt_disp_server = opt_disp_server,
        )


async def load_remote(
    find_kwargs: dict,
    extract_fn_kwargs: dict,
    opt_load: LoadingOptions,
    opt_client: ClientOptions,
    opt_pipe_server: PipelineOptions | None = None, # default values are chosen by server
    opt_disp_server: DisplayOptions | None = None,
    opt_pipe_local: PipelineOptions | None = None,
    opt_disp_local: DisplayOptions | None = None,
    forbid_remote_mongo: bool = True,
    mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient = None,
) -> list[dict]:

    r"""`rpc_server.py` must be running on NAS."""

    await process_remote(
        find_kwargs = find_kwargs,
        extract_fn_kwargs = extract_fn_kwargs,
        opt_load = opt_load,
        opt_client = opt_client,
        opt_pipe = opt_pipe_server,
        opt_disp = opt_disp_server,
        forbid_remote_mongo = forbid_remote_mongo,
    )

    return await load_local(
        find_kwargs = find_kwargs,
        extract_fn_kwargs = extract_fn_kwargs,
        opt_load = opt_load,
        opt_pipe = opt_pipe_local,
        opt_disp = opt_disp_local,
        mongo = mongo,
    )
