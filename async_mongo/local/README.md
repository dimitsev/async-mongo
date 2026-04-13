Mongo-related recommendations:

- List your collection's indexes and then make an AI explain to you if one of these indexes is optimal for your query or if you need to add a new index to the collection.

```
with pymongo.MongoClient(ip, port) as mongo:
mongo[database][collection].index_information()
```

- You can force mongo to use index `"x"` by passing `hint = "x"` as part of your query. If you don't specify an index, mongo sometimes chooses a suboptimal index and the resulting query takes many times longer. If that suboptimal index is not needed for any of your queries, delete it.

Code-related recommendations:

- Optimize your `process_fn` to hold python's global interpreter lock (GIL) as little as possible. While `process_fn` holds the GIL, the entire loading and processing machinery (consisting of `producer`, `resolver` and `consumer` below) stands still.
- Multiprocessing would circumvent the GIL but would also require data serialization across process boundaries, which is expensive. Additionally, `process_fn` would have to be picklable, which is an annoying restriction. It's better to just optimize the hell out of `process_fn`, so that it doesn't hold the GIL for long. (For example, `pickle.loads()` and numpy operations do *not* hold the GIL.)
