import typing
from dataclasses import dataclass, field


@dataclass
class LoadRemoteOptions:

    r"""Central options object for `load_remote` / `MongoStreamerClient`.
    Instantiate, then access/update values:

        opts = LoadRemoteOptions(
            server_ip = "10.0.0.10",
            cache_collection = "my_cache",
        )
        opts.n_threads_client = 4

    Pass to `load_remote`:

        results = await load_remote(
            database = "mydb", doc_collection = "mycoll",
            opt = opts,
        )

    Or use the lower-level `MongoStreamerClient`:

        async with MongoStreamerClient(opt=opts) as client:
            results = await client.run(
                database = "mydb", doc_collection = "mycoll",
                opt = opts,
            )

    The bad news: Jupyter's autoreload-magic does not apply
    to this class definition (for some reason?). If you want to
    change this definition, you have to restart your jupyter kernel."""


    #######################
    ### GLOBAL DEFAULTS ###
    #######################


    ### extract_fn arguments ###
    extract_fn_factory: typing.Literal["dummy", "roi", "tweezers"] = "tweezers"
    extract_fn_kwargs: dict = field(default_factory=dict)

    ### get_link_resolver arguments ###
    tweezer_pic_camera: typing.Literal["all", "bottom", "top"] = "all"
    tweezer_pic_exclude: dict[str, list[int]] | None = None
    tweezer_pic_include: dict[str, list[int]] | None = None

    ### get_process_fn arguments ###
    toss_keys: list[str] = field(default_factory=list)
    keep_keys: list[str] = field(default_factory=list)
    record_processing_time: bool = False

    ### mongo ###
    cache_collection: str = "extract_cache"

    ### server-side pipeline arguments (sent via RPC to the server) ###
    n_semaphore_resolver: int = 128
    n_threads_server: int | None = None # defaults on the server to `psutil.cpu_count(logical=False) - 1`
    loading_queue_size: int = 0
    processing_queue_size: int = 1000
    stream_queue_size: int = 500

    ### client-side pipeline arguments ###
    n_threads_client: int = 1

    ### connection arguments ###
    server_ip: str = "10.0.0.10"
    rpc_port: int = 5000
    stream_port: int = 5001
    progress_interval: float = 0.5 # in seconds

    ### additional pymongo `find` kwargs (e.g. filter, sort, projection, skip, limit) ###
    find_kwargs: dict = field(default_factory=dict)


    ###############
    ### METHODS ###
    ###############

    r"""No methods so far."""


    ###########################
    ### RUN-TIME ATTRIBUTES ###
    ###########################

    r"""No run-time attributes so far."""
