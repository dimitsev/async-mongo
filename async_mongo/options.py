import typing
from dataclasses import dataclass, field
import os

import psutil

from .extract_fns import EXTRACT_FN_FACTORIES
from .hashing import compute_extract_hashes


defaults_m1 = dict(
    mongo_host = "10.0.0.11",
    mongo_port = 27017,
    database = "m1_experiment_v2",
    rpc_host = "10.0.0.11",
)

defaults_cryo = dict(
    mongo_host = "10.0.0.10",
    mongo_port = 28017,
    database = "m1p5_cryo_experiment",
    rpc_host = "10.0.0.10",
)


def get_overrides() -> dict:
    overrides = {}

    if (env_host := os.environ.get("ASYNC_MONGO_HOST")):
        overrides["mongo_host"] = env_host
    
    return overrides


@dataclass
class Options:

    r"""Central options object for all loading functions.
    Instantiate, then access/update values:

    opts = Options.m1(
        tweezer_pic_camera = "bottom",
        toss_keys = ["^config\."],
    )
    opts.n_threads_consumer = 7

    The bad news: Jupyter's autoreload-magic does not apply
    to this class definition (for some reason?). If you want to
    change this definition, you have to restart your jupyter kernel."""


    ####################
    ### LAB DEFAULTS ###
    ####################

    @classmethod
    def m1(cls, **kwargs):
        return cls(**(defaults_m1|get_overrides()|kwargs))

    @classmethod
    def cryo(cls, **kwargs):
        return cls(**(defaults_cryo|get_overrides()|kwargs))


    #######################
    ### GLOBAL DEFAULTS ###
    #######################

    ### Mongo ###
    mongo_host: str
    mongo_port: int
    database: str
    doc_collection: str = "experiment_data"
    pic_collection: str = "pictures"
    cache_collection: str = "extract_cache"

    ### sipyco RPC server ###
    rpc_host: str = None # [ONLY REMOTE]
    rpc_port: int = 5000 # [ONLY REMOTE]
    stream_port: int = 5001 # [ONLY REMOTE] for TCP-streaming of results which bypasses pyon

    ### `extract_fn` arguments ###
    extract_fn_factory: typing.Callable | typing.Literal["dummy", "roi", "tweezers"] = "tweezers"

    ### `get_link_resolver` arguments (ignored if `link_resolver` is provided) ###
    tweezer_pic_camera: typing.Literal["all", "bottom", "top"] = "all"
    tweezer_pic_exclude: dict[str, list[int]] = field(default_factory=lambda: {"bottom": [], "top": []})
    tweezer_pic_include: dict[str, list[int]] = field(default_factory=lambda: {"bottom": [], "top": []})

    ### `get_process_fn` arguments (ignored if `process_fn` is provided) ###
    toss_keys: list[str] = field(default_factory=lambda: [])
    keep_keys: list[str] = field(default_factory=lambda: [])
    record_processing_time: bool = False

    ### user overrides ###
    link_resolver: typing.Literal["dummy"] | typing.Callable | type | None = None # [ONLY LOCAL] overrides `get_link_resolver(...)`
    process_fn: typing.Callable | None = None # [ONLY LOCAL] overrides `get_process_fn(...)`

    ### maximum numbers of concurrent calls ###
    n_semaphore_resolver: int = 16 # fetches from pic_collection and cache_collection
    n_threads_consumer: int | None = None # threads execute process_fn, defaults to `psutil.cpu_count(logical=False) - 1`
    n_semaphore_cache_writer: int = 16 # batch-writes to cache_collection
    n_threads_client: int | None = 1 # [ONLY REMOTE] threads read out TCP connection, defaults to `psutil.cpu_count(logical=False) - 1`

    ### maximum numbers of docs to keep in memory simultaneously ###
    loading_queue_size: int = 0 # from doc_collection (0 means unlimited)
    processing_queue_size: int = 1000 # from pic_collection and cache_collection
    stream_queue_size: int = 1000 # [ONLY REMOTE] final results, streamed to client via TCP connection

    ### cache writer batching ###
    cache_writer_batch_size: int = 100 # in pictures, triggers a mongo `insert_many` when reached
    cache_writer_batch_timeout: float = 0.5 # in seconds, triggers a mongo `insert_many` when reached
    
    ### tqdm progress bars ###
    show_producer_progress: bool = True
    show_resolver_progress: bool = True
    show_consumer_progress: bool = True
    show_cache_writer_progress: bool = True
    show_transfer_progress: bool = True # [ONLY REMOTE]
    progress_interval: float = 0.5 # [ONLY REMOTE] in seconds, how often client queries server for progress


    ###########################
    ### RUN-TIME ATTRIBUTES ###
    ###########################

    r"""These are populated once during the pipeline (from other fields
    and from `extract_fn_kwargs`). They are part of `opt` so that shared
    helpers (`get_link_resolver`, `get_cache_sink`, ...) can read them
    off the single opt object without re-deriving them."""

    use_cache: bool = None
    extract_code_hash: str = None
    extract_kwargs_hash: str = None


    ###############
    ### METHODS ###
    ###############

    def resolve_runtime(self, extract_fn_kwargs: dict) -> typing.Callable:

        r"""Populates run-time attributes that depend on other fields
        (and on `extract_fn_kwargs`), and returns the resolved
        `extract_fn_factory` callable. Called once at the start of each
        pipeline run. Idempotent for unchanged inputs."""

        if self.n_threads_consumer is None:
            self.n_threads_consumer = psutil.cpu_count(logical=False) - 1

        extract_fn_factory = self.extract_fn_factory
        if not callable(extract_fn_factory):
            extract_fn_factory = EXTRACT_FN_FACTORIES[self.extract_fn_factory]

        self.use_cache = (
            self.extract_fn_factory == "tweezers"
            and not extract_fn_kwargs.get("keep_pictures", False)
        )
        
        if self.use_cache:
            self.extract_code_hash, self.extract_kwargs_hash = compute_extract_hashes(
                extract_fn_factory = extract_fn_factory,
                extract_fn_kwargs = extract_fn_kwargs,
            )

        return extract_fn_factory
