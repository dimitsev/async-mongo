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
class LoadLocalOptions:

    r"""Central options object for `load_local`.
    Instantiate via a variant classmethod, then access/update values:

        opts = LoadLocalOptions.defaults_tweezers(
            cache_collection = "my_cache",
            extract_fn_kwargs = {...},
        )
        opts.n_threads_consumer = 16

    Pass to `load_local`:

        async with pymongo.asynchronous.mongo_client.AsyncMongoClient(ip, port) as mongo:
            results = await load_local(
                mongo = mongo, database = "mydb", doc_collection = "mycoll",
                **opts.as_kwargs(),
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


    extract_fn_factory: typing.Callable | typing.Literal["dummy", "roi", "tweezers"]


    #######################
    ### GLOBAL DEFAULTS ###
    #######################


    ### extract_fn arguments ###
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


    def as_kwargs(self) -> dict:
        r"""Flat dict suitable for `load_local(**opts.as_kwargs())`.
        The contents of `self.find_kwargs` are merged at the top level
        so they reach `load_local`'s `**find_kwargs`."""
        d = {
            "extract_fn_factory": self.extract_fn_factory,
            "extract_fn_kwargs": self.extract_fn_kwargs,
            "tweezer_pic_camera": self.tweezer_pic_camera,
            "tweezer_pic_exclude": self.tweezer_pic_exclude,
            "tweezer_pic_include": self.tweezer_pic_include,
            "toss_keys": self.toss_keys,
            "keep_keys": self.keep_keys,
            "record_processing_time": self.record_processing_time,
            "link_resolver": self.link_resolver,
            "process_fn": self.process_fn,
            "cache_collection": self.cache_collection,
            "n_semaphore_resolver": self.n_semaphore_resolver,
            "n_threads_consumer": self.n_threads_consumer,
            "n_semaphore_cache_writer": self.n_semaphore_cache_writer,
            "show_producer_progress": self.show_producer_progress,
            "show_resolver_progress": self.show_resolver_progress,
            "show_consumer_progress": self.show_consumer_progress,
        }
        d.update(self.find_kwargs)
        return d


    ###########################
    ### RUN-TIME ATTRIBUTES ###
    ###########################

    r"""No run-time attributes so far."""
