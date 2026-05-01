import asyncio
import contextlib
import dataclasses

from tqdm.auto import tqdm

from .options import ServerOptions, ClientOptions
from ..errors import RemoteException


def enforce_server_rules():

    find_kwargs["projection"] = {"_id": False, "pictures": True, "picture_keys": True}

    opt = Options(**opts)

    allowed_extract_fns = ["tweezers"]

    if opt.extract_fn_factory not in allowed_extract_fns:
        raise ValueError(f"`load_remote()` supports only `opt.extract_fn_factory in {allowed_extract_fns}`. Use `load_local()`.")

    if opt.keep_pictures:
        raise ValueError(f"`load_remote()` does not support `opt.keep_pictures=True`. Use `load_local()`.")
    
    if "rois" not in extract_fn_kwargs:
        raise ValueError(f"`load_remote()` cannot run without `extract_fn_kwargs[\"rois\"]`. Use `load_local()`.")


    return find_kwargs


class MongoStreamerClient:

    def __init__(
        self,
        opt_local: LocalOptions,
        opt_server: ServerOptions,
        opt_client: ClientOptions,
    ):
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
        run_id = run_config["run_id"]
        bar_descriptions = run_config["bar_descriptions"]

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
                leave = opt.leave_bars,
                disable = not enable,
                # unit = " experimental shots",
            )

        with contextlib.ExitStack() as stack:

            server_bars = {
                worker_name: stack.enter_context(tqdm_bar(f"[{opt.rpc_host}:{opt.rpc_port}] {desc}", i, enabled))
                for i, (worker_name, (desc, enabled)) in enumerate(bar_descriptions.items())
            }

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
