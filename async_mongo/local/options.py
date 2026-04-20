import typing
from dataclasses import dataclass, field


@dataclass
class LoadLocalOptions:

    r"""Central options object for `load_local` / `find_and_process`.
    Instantiate, then access/update values:

        opts = LoadLocalOptions(
            host = "10.0.0.11",
            cache_collection = "my_cache",
        )
        opts.n_threads_consumer = 16

    Pass to `load_local`:

        results = await load_local(
            opt = opts,
            extract_fn_kwargs = {...},
            find_kwargs = {"filter": {...}, "limit": 100},
        )

    The bad news: Jupyter's autoreload-magic does not apply
    to this class definition (for some reason?). If you want to
    change this definition, you have to restart your jupyter kernel."""


    #######################
    ### GLOBAL DEFAULTS ###
    #######################


    ### mongo ###
    host: str = "10.0.0.11"
    port: int = 27017
    database: str = "m1_experiment_v2"
    doc_collection: str = "experiment_data"
    cache_collection: str = "extract_cache"

    ### extract_fn arguments ###
    extract_fn_factory: typing.Callable | typing.Literal["dummy", "roi", "tweezers"] = "tweezers"

    ### get_link_resolver arguments (ignored if `link_resolver` is provided) ###
    tweezer_pic_camera: typing.Literal["all", "bottom", "top"] = "all"
    tweezer_pic_exclude: dict[str, list[int]] = field(default_factory=lambda: {"bottom": [], "top": []})
    tweezer_pic_include: dict[str, list[int]] = field(default_factory=lambda: {"bottom": [], "top": []})

    ### get_process_fn arguments (ignored if `process_fn` is provided) ###
    toss_keys: list[str] = field(default_factory=list)
    keep_keys: list[str] = field(default_factory=list)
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
