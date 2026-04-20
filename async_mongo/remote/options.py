import typing
from dataclasses import dataclass, field


@dataclass
class LoadRemoteOptions:

    r"""Central options object for `load_remote` / `MongoStreamerClient`.
    Instantiate, then access/update values:

        opts = LoadRemoteOptions(
            server_ip = "10.0.0.10",
            host = "10.0.0.11",
            cache_collection = "my_cache",
        )
        opts.n_threads_client = 4

    Pass to `load_remote`:

        results = await load_remote(
            opt = opts,
            extract_fn_kwargs = {...},
            find_kwargs = {"filter": {...}, "limit": 100},
        )

    Or use the lower-level `MongoStreamerClient`:

        async with MongoStreamerClient(opt=opts) as client:
            results = await client.run(
                extract_fn_kwargs = {...},
                find_kwargs = {...},
            )

    The bad news: Jupyter's autoreload-magic does not apply
    to this class definition (for some reason?). If you want to
    change this definition, you have to restart your jupyter kernel."""


    #######################
    ### GLOBAL DEFAULTS ###
    #######################


    ### mongo (forwarded via RPC to the server so it connects to the right DB) ###
    host: str = "10.0.0.11"
    port: int = 27017
    database: str = "m1_experiment_v2"
    doc_collection: str = "experiment_data"
    cache_collection: str = "extract_cache"

    ### extract_fn arguments ###
    extract_fn_factory: typing.Callable | typing.Literal["dummy", "roi", "tweezers"] = "tweezers"

    ### get_link_resolver arguments ###
    tweezer_pic_camera: typing.Literal["all", "bottom", "top"] = "all"
    tweezer_pic_exclude: dict[str, list[int]] = field(default_factory=lambda: {"bottom": [], "top": []})
    tweezer_pic_include: dict[str, list[int]] = field(default_factory=lambda: {"bottom": [], "top": []})

    ### get_process_fn arguments ###
    toss_keys: list[str] = field(default_factory=list)
    keep_keys: list[str] = field(default_factory=list)
    record_processing_time: bool = False

    ### server-side pipeline arguments (forwarded via RPC to the server) ###
    n_semaphore_resolver: int = 128
    n_semaphore_cache_writer: int = 128
    n_threads_server: int | None = None # defaults on the server to `psutil.cpu_count(logical=False) - 1`
    loading_queue_size: int = 0
    processing_queue_size: int = 1000
    stream_queue_size: int = 500

    ### client-side pipeline arguments ###
    n_threads_client: int = 1

    ### NAS server connection arguments ###
    server_ip: str = "10.0.0.10"
    rpc_port: int = 5000
    stream_port: int = 5001
    progress_interval: float = 0.5 # in seconds


    ###############
    ### METHODS ###
    ###############

    r"""No methods so far."""


    ###########################
    ### RUN-TIME ATTRIBUTES ###
    ###########################

    r"""These are populated once during the pipeline (from other fields
    and from `extract_fn_kwargs`). They are part of `opt` so that shared
    helpers (`get_link_resolver`, `get_cache_sink`, ...) can read them
    off the single opt object without re-deriving them."""

    use_cache: bool = False
    extract_code_hash: str = ""
    extract_kwargs_hash: str = ""
