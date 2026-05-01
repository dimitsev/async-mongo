from dataclasses import dataclass, field
import os
import pathlib
import typing

from .extract_fns import EXTRACT_FN_FACTORIES
from .hashing import compute_extract_hash


r"""Jupyter's autoreload-magic does not apply to dataclass definitions.
If you want to change one, you have to restart your jupyter kernel."""


DEFAULT_HOST_M1 = "10.0.0.11"
DEFAULT_HOST_CRYO = "10.0.0.10"
DEFAULT_RPC_BIND = "0.0.0.0"
DEFAULT_RPC_PORT = 5555

# resolves to `<repo>/docker/logs/server.log`. Inside the docker
# container this lands on the host via the bind mount in `compose.yaml`,
# so logs survive `docker-compose up -d --force-recreate`. The parent
# directory is auto-created by `setup_logging`.
DEFAULT_LOG_PATH = pathlib.Path(__file__).resolve().parents[2] / "docker" / "logs" / "server.log"


def get_overrides() -> dict:
    overrides = {}

    if (env_host := os.environ.get("ASYNC_MONGO_HOST")):
        overrides["mongo_host"] = env_host
        # see `m1@m1-computing-1:~/jupyterhub/docker-compose.yml`
        # which sets `environment: ASYNC_MONGO_HOST: "192.168.0.2"`
    
    return overrides


@dataclass
class LoadingOptions:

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
        defaults = dict(
            mongo_host = DEFAULT_HOST_M1,
            mongo_port = 27017,
            database = "m1_experiment_v2",
            doc_collection = "experiment_data",
            pic_collection = "pictures",
            cache_collection = "extract_cache",
        )
        return cls(**(defaults|get_overrides()|kwargs))

    @classmethod
    def cryo(cls, **kwargs):
        defaults = dict(
            mongo_host = "10.0.0.10",
            mongo_port = 28017,
            database = "m1p5_cryo_experiment",
            doc_collection = "experiment_data",
            pic_collection = "pictures",
            cache_collection = "extract_cache",
        )
        return cls(**(defaults_cryo|get_overrides()|kwargs))


    #######################
    ### GLOBAL DEFAULTS ###
    #######################

    ### Mongo ###
    mongo_host: str
    mongo_port: int
    database: str
    doc_collection: str
    pic_collection: str
    cache_collection: str

    ### `get_link_resolver` arguments (ignored if `link_resolver` is provided) ###
    tweezer_pic_camera: typing.Literal["all", "bottom", "top"] = "all" # **only** this camera's pictures are kept
    tweezer_pic_exclude: dict[str, list[int]] = field(default_factory=lambda: {"bottom": [], "top": []}) # these pictures never leave the Mongo server
    tweezer_pic_include: dict[str, list[int]] = field(default_factory=lambda: {"bottom": [], "top": []}) # **only** these pictures leave the Mongo server
    # You can give numbers that don't exist in the database; they have no effect.

    ### `get_process_fn` arguments (ignored if `process_fn` is provided) ###
    keep_pictures: bool = False # if True, keeps the matched picture in the doc (renamed without the "pictures." prefix); disables caching
    toss_keys: list[str] = field(default_factory=lambda: []) # these keys are deleted; accepts regex
    keep_keys: list[str] = field(default_factory=lambda: []) # **only** these keys are kept; accepts regex
    record_processing_time: bool = False # adds dict key with `process_fn`-duration of each document in seconds

    ### `extract_fn` arguments ###
    extract_fn_factory: typing.Literal["dummy", "mot", "tweezers"] = "tweezers"


    ###########################
    ### RUN-TIME ATTRIBUTES ###
    ###########################

    r"""These are populated once during the pipeline (from other fields
    and from `extract_fn_kwargs`). They are part of `opt` so that shared
    helpers (`get_link_resolver`, `generate_cache_docs`, ...) can read them
    off the single opt object without re-deriving them."""

    use_cache: bool = None
    extract_hash: str = None
    cache_lookup_latest: bool = None # ignore `extract_hash` and load most recent cache doc per `picture_key`; cache writes are disabled
    extract_hash_0: str = None # very first extract hash retrieved in case of `cache_lookup_latest`
    do_cache_writes: bool = None


    ###############
    ### METHODS ###
    ###############

    def resolve_runtime(self, extract_fn_kwargs: dict) -> typing.Callable:

        r"""Populates run-time attributes that depend on other fields
        (and on `extract_fn_kwargs`), and returns the resolved
        `extract_fn_factory` callable. Called once at the start of each
        pipeline run. Idempotent for unchanged inputs."""

        self.use_cache = self.extract_fn_factory == "tweezers" and not self.keep_pictures
        self.cache_lookup_latest = self.use_cache and "rois" not in extract_fn_kwargs
        self.do_cache_writes = self.use_cache and not self.cache_lookup_latest

        if callable(self.extract_fn_factory):
            extract_fn_factory = self.extract_fn_factory
        elif self.cache_lookup_latest:
            extract_fn_factory = EXTRACT_FN_FACTORIES["cache_lookup_latest"]
        else:
            extract_fn_factory = EXTRACT_FN_FACTORIES[self.extract_fn_factory]

        if self.use_cache and not self.cache_lookup_latest:
            self.extract_hash = compute_extract_hash(
                extract_fn_factory = extract_fn_factory,
                extract_fn_kwargs = extract_fn_kwargs,
            )

        return extract_fn_factory


@dataclass
class PipelineOptions:

    ### maximum numbers of concurrent calls ###
    # default values were tested to be best on 6 CPU cores and 10 Gbit/s link to NAS
    n_workers_resolver: int = 4 # async workers fetch from pic_collection and cache_collection
    n_threads_consumer: int = 1 # threads execute process_fn
    n_workers_consumer: int = 4 # async workers distribute processed docs
    n_workers_cache_writer: int = 4 # async workers batch-write to cache_collection

    ### limits on memory usage (0 means unlimited) ###
    loading_queue_size: int = 100 # in documents, from doc_collection (1 doc. per exp. shot)
    processing_queue_size: int = 100 # in documents, from pic_collection or cache_collection (1 doc. per exp. shot)
    cache_queue_size: int = 100 # in documents, to cache_collection (1 doc. per exp. shot)

    ### cache writer batching ###
    cache_writer_batch_size: int = 100 # in pictures, triggers a mongo `insert_many` when reached

    ### tqdm progress bars ###
    show_producer_progress: bool = True
    show_resolver_progress: bool = True
    show_consumer_progress: bool = True
    show_cache_writer_progress: bool = True
    leave_bars: bool = True # keep bars around after loading completes


@dataclass
class ClientOptions:

    @classmethod
    def m1(cls, **kwargs):
        defaults = dict(
            rpc_host = DEFAULT_HOST_M1,
        )
        return cls(**(defaults|get_overrides()|kwargs))

    @classmethod
    def cryo(cls, **kwargs):
        defaults = dict(
            rpc_host = DEFAULT_HOST_CRYO,
        )
        return cls(**(defaults|get_overrides()|kwargs))

    ### sipyco RPC server ###
    rpc_host: str
    rpc_port: int = DEFAULT_RPC_PORT

    ### tqdm progress bars ###
    progress_interval: float = 0.5 # in seconds, how often client queries server for progress
    leave_bars: bool = True # keep bars around after loading completes
