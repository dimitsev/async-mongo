import typing
from dataclasses import dataclass, field


@dataclass
class LoadLocalOptions:

    r"""Central options object for `load_local`.
    Instantiate, then access/update values:

        opts = LoadLocalOptions(
            cache_collection = "my_cache",
            extract_fn_kwargs = {...},
        )
        opts.n_threads_consumer = 16

    Pass to `load_local`:

        async with pymongo.asynchronous.mongo_client.AsyncMongoClient(ip, port) as mongo:
            results = await load_local(
                mongo = mongo, database = "mydb", doc_collection = "mycoll",
                opt = opts,
            )

    The bad news: Jupyter's autoreload-magic does not apply
    to this class definition (for some reason?). If you want to
    change this definition, you have to restart your jupyter kernel."""


    #######################
    ### GLOBAL DEFAULTS ###
    #######################


    ### extract_fn arguments ###
    extract_fn_factory: typing.Callable | typing.Literal["dummy", "roi", "tweezers"] = "tweezers"
    extract_fn_kwargs: dict = field(default_factory=dict)

    ### get_link_resolver arguments (ignored if `link_resolver` is provided) ###
    tweezer_pic_camera: typing.Literal["all", "bottom", "top"] = "all"
    tweezer_pic_exclude: dict[str, list[int]] | None = None
    tweezer_pic_include: dict[str, list[int]] | None = None

    ### get_process_fn arguments (ignored if `process_fn` is provided) ###
    toss_keys: list[str] = field(default_factory=list)
    keep_keys: list[str] = field(default_factory=list)
    record_processing_time: bool = False

    ### user overrides ###
    link_resolver: typing.Literal["dummy"] | typing.Callable | type | None = None
    process_fn: typing.Callable | None = None

    ### mongo ###
    cache_collection: str = "extract_cache"

    ### pipeline arguments ###
    n_semaphore_resolver: int = 128
    n_threads_consumer: int | None = None # defaults to `psutil.cpu_count(logical=False) - 1`
    n_semaphore_cache_writer: int = 128
    show_producer_progress: bool = True
    show_resolver_progress: bool = True
    show_consumer_progress: bool = True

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
