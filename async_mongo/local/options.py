import typing
from dataclasses import dataclass, field


defaults_m1 = dict(
    host = "10.0.0.11",
    port = 27017,
    database = "m1_experiment_v2",
)


defaults_cryo = dict(
    host = "10.0.0.10",
    port = 28017,
    database = "m1p5_cryo_experiment",
)


@dataclass
class LocalOptions:

    r"""Central options object for all loading functions.
    Instantiate, then access/update values:

    opts = LocalOptions.m1(
        tweezer_pic_camera = "bottom",
        toss_keys = ["^config\."],
    )
    opts.n_threads_consumer = 7

    The bad news: Jupyter's autoreload-magic does not apply
    to this class definition (for some reason?). If you want to
    change this definition, you have to restart your jupyter kernel."""
    

    @classmethod
    def m1(cls, **kwargs):
        return cls(**(defaults_m1|kwargs))

    @classmethod
    def cryo(cls, **kwargs):
        return cls(**(defaults_cryo|kwargs))


    #######################
    ### GLOBAL DEFAULTS ###
    #######################

    ### mongo ###
    host: str
    port: int
    database: str
    doc_collection: str = "experiment_data"
    pic_collection: str = "pictures"
    cache_collection: str = "extract_cache"

    ### extract_fn arguments ###
    extract_fn_factory: typing.Callable | typing.Literal["dummy", "roi", "tweezers"] = "tweezers"

    ### get_link_resolver arguments (ignored if `link_resolver` is provided) ###
    tweezer_pic_camera: typing.Literal["all", "bottom", "top"] = "all"
    tweezer_pic_exclude: dict[str, list[int]] = field(default_factory=lambda: {"bottom": [], "top": []})
    tweezer_pic_include: dict[str, list[int]] = field(default_factory=lambda: {"bottom": [], "top": []})

    ### get_process_fn arguments (ignored if `process_fn` is provided) ###
    toss_keys: list[str] = field(default_factory=lambda: [])
    keep_keys: list[str] = field(default_factory=lambda: [])
    record_processing_time: bool = False

    ### user overrides ###
    link_resolver: typing.Literal["dummy"] | typing.Callable | type | None = None
    process_fn: typing.Callable | None = None

    ### pipeline arguments ###
    n_semaphore_resolver: int = 128
    n_threads_consumer: int | None = None # defaults to `psutil.cpu_count(logical=False) - 1`
    n_semaphore_cache_writer: int = 128
    show_producer_progress: bool = True
    show_resolver_progress: bool = True
    show_consumer_progress: bool = True
    show_cache_writer_progress: bool = True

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
