import typing
import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor

import psutil
import pymongo
import pymongo.asynchronous.mongo_client
from tqdm.auto import tqdm


class _default_LinkResolver:
    
    r"""This class is just a dummy. Write your own in `link_resolvers.py`!"""
    
    def __init__(
        self,
        mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient, # is handled externally; no need to close
        database: str,
        collection: str,
    ):
        pass # instantiate mongo objects here, such as `self.db = mongo[database]`; no need to clean them up
    
    async def __aenter__(self):
        return self # open other connections here
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        pass # close other connections here
    
    async def __call__(self, doc: dict) -> dict:
        return doc # resolve links inside `doc`, such as ObjectIds


def _default_process_fn(doc: dict) -> dict:
    
    r"""This function is just a dummy. Write your own in `process_fns.py`!"""
    
    return doc # optimize this function to hold python's GIL as little as possible


r"""
Mongo-related recommendations:

- List your collection's indexes via
  ```
  with pymongo.MongoClient(ip, port) as mongo:
      mongo[database][collection].index_information()
  ```
  and then make an AI explain to you if one of these
  indexes is optimal for your query or if you need to
  add a new index to the collection.
  
- You can force mongo to use index `"x"` by passing
  `hint = "x"` as part of your query. If you don't specify
  an index, mongo sometimes chooses a suboptimal index
  and the resulting query takes many times longer.
  If that suboptimal index is not needed for any of your
  queries, delete it.

Code-related recommendations:

- Optimize your `process_fn` to hold python's global interpreter
  lock (GIL) as little as possible. While `process_fn` holds the GIL,
  the entire loading and processing machinery (consisting of `producer`,
  `resolver` and `consumer` below) stands still.
  
- Multiprocessing would circumvent the GIL but would also
  require data serialization across process boundaries, which
  is expensive. Additionally, `process_fn` would have to be
  picklable, which is an annoying restriction. It's better to
  just optimize the hell out of `process_fn`, so that it doesn't
  hold the GIL for long. (For example, `pickle.loads()` and
  numpy operations do *not* hold the GIL.)
"""


async def find_and_process(
    mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient, # open mongo async connection
    database: str,
    collection: str,
    link_resolver: type = _default_LinkResolver,
    process_fn: typing.Callable = _default_process_fn,
    n_threads: int = None, # number of child threads that will execute `process_fn(doc)`
    show_producer_progress: bool = True,
    show_resolver_progress: bool = True,
    show_consumer_progress: bool = True,
    **find_kwargs, # see documentation of `pymongo.collection.Collection.find()`
) -> list[dict]:
    
    r"""
    Wrap this function:
    
    async with pymongo.asynchronous.mongo_client.AsyncMongoClient(ip, port) as mongo:
        results = await find_and_process(mongo=mongo, ...)
    """
    
    coll = mongo[database][collection]

    # Logically, `pymongo.collection.Collection.count_documents()`
    # should accept the same kwargs as `.find()`, but it doesn't.
    # Check the documentation for updates, once in a while.
    count_allowed_kwarg_names = ["skip", "limit", "collation", "hint"]
    count_kwargs = {k: v for k, v in find_kwargs.items() if k in count_allowed_kwarg_names}
    
    n_docs = await coll.count_documents(find_kwargs.get("filter", {}), **count_kwargs)
    
    if n_threads is None:
        n_threads = psutil.cpu_count(logical=False)-1 # leave one physical core free for the main thread
    
    loading_queue = asyncio.Queue() # experiment shot docs are small, so we can load all of them at once
    processing_queue = asyncio.Queue(maxsize=1000) # pictures are large, so we never keep more than `maxsize` in memory
    # Note: `asyncio.Queue().get()` and `asyncio.Queue().put()` do not serialize objects
    #        they only copy references (pointers) around, so they are lightning fast
    
    async def producer():
        with tqdm(total=n_docs, desc="exp. shots (network-limited)", position=0, leave=True, disable=not show_producer_progress) as bar:
            async with coll.find(**find_kwargs) as cursor:
                async for doc in cursor:
                    await loading_queue.put(doc)
                    bar.update(1)
                await loading_queue.put(None)
    
    async def resolver():
        sem = asyncio.Semaphore(18) # maximum number of concurrent picture fetches
        
        with tqdm(total=n_docs, desc="pictures (network-limited)", position=1, leave=True, disable=not show_resolver_progress) as bar:
            async with link_resolver(mongo, database, collection) as resolve:
                pending = set()
                
                async def resolve_and_enqueue(doc):
                    async with sem:
                        doc_resolved = await resolve(doc)
                    await processing_queue.put(doc_resolved)
                    bar.update(1)
                
                while True:
                    doc = await loading_queue.get()
                    if doc is None:
                        break
                    task = asyncio.create_task(resolve_and_enqueue(doc))
                    pending.add(task)
                    task.add_done_callback(pending.discard)
                
                await asyncio.gather(*pending)
                await processing_queue.put(None)
    
    async def consumer() -> list[dict]:
        tqdm_lock = threading.Lock()
        with tqdm(total=n_docs, desc="processing (CPU-limited)", position=2, leave=True, disable=not show_consumer_progress) as bar:
            
            def process_fn_tqdm(doc: dict) -> dict:
                result = process_fn(doc)
                # as long as `process_fn(doc)` holds python's GIL, `producer` and `resolver` stand still
                with tqdm_lock:
                    bar.update(1)
                return result
            
            loop = asyncio.get_running_loop()
            futures = []
            with ThreadPoolExecutor(max_workers=n_threads) as executor:
                
                while True:
                    doc = await processing_queue.get() # keeps control if queue contains at least 1 item
                    if doc is None:
                        break
                    futures.append(loop.run_in_executor(executor, process_fn_tqdm, doc))
                    # `process_fn_tqdm(doc)` starts running as soon as a thread becomes available;
                    # scheduling via `loop.run_in_executor()` takes approx. 20 us and is
                    # completely independent of the size or complexity of `process_fn`
                
                results = list(await asyncio.gather(*futures)) # must be inside `executor` context
        
        return results
    
    return (await asyncio.gather(producer(), resolver(), consumer()))[2]
