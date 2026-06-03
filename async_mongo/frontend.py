import pymongo

from .local.local import find_process_return
from .remote.client import ProcessingClient
from .options import LoadingOptions, PipelineOptions, DisplayOptions, ClientOptions


r"""
To load shot docs without analyzing anything:

from async_mongo import load_local, LoadingOptions, flatten_dict

edf = pd.DataFrame(await load_local(
    find_kwargs = {
        "filter": {
            "parameters.date": {
                "$gt": pd.Timestamp("2026-01-23 17:30:00"),
                "$lt": pd.Timestamp("2026-01-23 20:45:00"),
            },
        },
        "projection": {"config": False},
    },
    extract_fn_kwargs = {},
    opt_load = LoadingOptions.m1(
        link_resolver = "dummy",
        process_fn = lambda doc: (flatten_dict(doc), {}),
    ),
))
edf
"""


async def load_local(
    find_kwargs: dict,
    extract_fn_kwargs: dict,
    opt_load: LoadingOptions,
    opt_pipe: PipelineOptions | None = None,
    opt_disp: DisplayOptions | None = None,
    mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient | None = None,
) -> list[dict]:

    r"""Pass `extract_fn_kwargs` without "rois" to load the latest extracted dataset."""

    if opt_pipe is None:
        opt_pipe = PipelineOptions()

    if opt_disp is None:
        opt_disp = DisplayOptions()

    if mongo is None:
        async with pymongo.asynchronous.mongo_client.AsyncMongoClient(opt_load.mongo_host, opt_load.mongo_port) as mongo:
            return await find_process_return(
                find_kwargs = find_kwargs,
                extract_fn_kwargs = extract_fn_kwargs,
                opt_load = opt_load,
                opt_pipe = opt_pipe,
                opt_disp = opt_disp,
                mongo = mongo,
            )
    else:
        return await find_process_return(
            find_kwargs = find_kwargs,
            extract_fn_kwargs = extract_fn_kwargs,
            opt_load = opt_load,
            opt_pipe = opt_pipe,
            opt_disp = opt_disp,
            mongo = mongo,
        )


async def process_remote(
    find_kwargs: dict,
    extract_fn_kwargs: dict,
    opt_load: LoadingOptions,
    opt_client: ClientOptions | None = None,
    opt_pipe_server: PipelineOptions | None = None, # default values are chosen by server
    opt_disp_server: DisplayOptions | None = None,
    forbid_remote_mongo: bool = True,
    client: ProcessingClient | None = None,
):
    r"""`rpc_server.py` must be running on NAS.
    You must pass `extract_fn_kwargs` with "rois"."""

    if forbid_remote_mongo and opt_load.mongo_host != "localhost":
        raise RuntimeError("RPC server and mongo are on different machines. Just use `load_local()`.")

    if opt_disp_server is None:
        opt_disp_server = DisplayOptions()
    
    if client is None:
        assert isinstance(opt_client, ClientOptions)
        async with ProcessingClient(opt_client=opt_client) as client:
            await client.run(
                find_kwargs = find_kwargs,
                extract_fn_kwargs = extract_fn_kwargs,
                opt_load = opt_load,
                opt_pipe_server = opt_pipe_server,
                opt_disp_server = opt_disp_server,
            )
    else:
        await client.run(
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
    opt_client: ClientOptions | None = None,
    opt_pipe_server: PipelineOptions | None = None, # default values are chosen by server
    opt_disp_server: DisplayOptions | None = None,
    opt_pipe_local: PipelineOptions | None = None,
    opt_disp_local: DisplayOptions | None = None,
    forbid_remote_mongo: bool = True,
    client: ProcessingClient | None = None,
    mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient = None,
) -> list[dict]:

    r"""`rpc_server.py` must be running on NAS.
    Pass `extract_fn_kwargs` without "rois" to load the latest extracted dataset."""

    if "rois" in extract_fn_kwargs:
        await process_remote(
            find_kwargs = find_kwargs,
            extract_fn_kwargs = extract_fn_kwargs,
            opt_load = opt_load,
            opt_client = opt_client,
            opt_pipe_server = opt_pipe_server,
            opt_disp_server = opt_disp_server,
            forbid_remote_mongo = forbid_remote_mongo,
            client = client,
        )

    return await load_local(
        find_kwargs = find_kwargs,
        extract_fn_kwargs = extract_fn_kwargs,
        opt_load = opt_load,
        opt_pipe = opt_pipe_local,
        opt_disp = opt_disp_local,
        mongo = mongo,
    )
