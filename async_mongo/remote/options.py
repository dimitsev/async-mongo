import typing
from dataclasses import dataclass, field


defaults_tweezers = dict(
    extract_fn_factory = "tweezers",
)

defaults_roi = dict(
    extract_fn_factory = "roi",
)

defaults_dummy = dict(
    extract_fn_factory = "dummy",
)


@dataclass
class LoadRemoteOptions:

    r"""Central options object for `load_remote` / `MongoStreamerClient`.
    Instantiate via a variant classmethod, then access/update values:

        opts = LoadRemoteOptions.defaults_tweezers(
            server_ip = "10.0.0.10",
            cache_collection = "my_cache",
        )
        opts.n_threads_client = 4

    Pass to `load_remote`:

        results = await load_remote(
            database = "mydb", doc_collection = "mycoll",
            **opts.as_kwargs(),
        )

    Or use the split accessors with the lower-level `MongoStreamerClient`:

        async with MongoStreamerClient(**opts.as_client_kwargs()) as client:
            results = await client.run(
                database = "mydb", doc_collection = "mycoll",
                **opts.as_run_kwargs(),
            )

    The bad news: Jupyter's autoreload-magic does not apply
    to this class definition (for some reason?). If you want to
    change this definition, you have to restart your jupyter kernel."""


    ##########################
    ### VARIANT DEFAULTS ###
    ##########################


    @classmethod
    def defaults_tweezers(cls, **kwargs):
        return cls(**(defaults_tweezers|kwargs))

    @classmethod
    def defaults_roi(cls, **kwargs):
        return cls(**(defaults_roi|kwargs))

    @classmethod
    def defaults_dummy(cls, **kwargs):
        return cls(**(defaults_dummy|kwargs))


    extract_fn_factory: typing.Literal["dummy", "roi", "tweezers"]


    #######################
    ### GLOBAL DEFAULTS ###
    #######################


    ### extract_fn arguments ###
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


    def as_client_kwargs(self) -> dict:
        r"""Dict suitable for `MongoStreamerClient(**opts.as_client_kwargs())`."""
        return {
            "server_ip": self.server_ip,
            "rpc_port": self.rpc_port,
            "stream_port": self.stream_port,
            "progress_interval": self.progress_interval,
        }

    def as_run_kwargs(self) -> dict:
        r"""Dict suitable for `client.run(**opts.as_run_kwargs())`."""
        return {
            "find_kwargs": self.find_kwargs or None,
            "cache_collection": self.cache_collection,
            "extract_fn_factory": self.extract_fn_factory,
            "extract_fn_kwargs": self.extract_fn_kwargs,
            "tweezer_pic_camera": self.tweezer_pic_camera,
            "tweezer_pic_exclude": self.tweezer_pic_exclude,
            "tweezer_pic_include": self.tweezer_pic_include,
            "resolver_concurrency": self.n_semaphore_resolver,
            "n_threads_server": self.n_threads_server,
            "n_threads_client": self.n_threads_client,
            "loading_queue_size": self.loading_queue_size,
            "processing_queue_size": self.processing_queue_size,
            "stream_queue_size": self.stream_queue_size,
        }

    def as_kwargs(self) -> dict:
        r"""Flat dict suitable for `load_remote(**opts.as_kwargs())`.
        The contents of `self.find_kwargs` are merged at the top level
        so they reach `load_remote`'s `**find_kwargs`."""
        d = {
            "cache_collection": self.cache_collection,
            "extract_fn_factory": self.extract_fn_factory,
            "extract_fn_kwargs": self.extract_fn_kwargs,
            "tweezer_pic_camera": self.tweezer_pic_camera,
            "tweezer_pic_exclude": self.tweezer_pic_exclude,
            "tweezer_pic_include": self.tweezer_pic_include,
            "n_semaphore_resolver": self.n_semaphore_resolver,
            "n_threads_server": self.n_threads_server,
            "n_threads_client": self.n_threads_client,
            "server_ip": self.server_ip,
            "rpc_port": self.rpc_port,
            "stream_port": self.stream_port,
        }
        d.update(self.find_kwargs)
        return d


    ###########################
    ### RUN-TIME ATTRIBUTES ###
    ###########################

    r"""No run-time attributes so far."""
