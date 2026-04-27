# Reading the NAS-side caches from a remote machine

The NAS (`m1-admin@10.0.0.11`) hosts two server-side data stores that
clients on remote machines can read out:

1. **The raw experiment cache** — MongoDB collections `experiment_data`
   (one document per experimental shot) and `pictures` (the picture
   blobs each shot links to). Served by `mongod` on TCP port `27017`.
2. **The extract cache** — MongoDB collection `extract_cache`. One
   document per `(pictures_id, picture_key, extract_code_hash,
   extract_kwargs_hash)` tuple, holding the output of `extract_fn` for
   that picture under that code/kwargs combination. Populated lazily
   the first time a picture is processed; reused on every subsequent
   run with the same hashes. Lives in the same `mongod` instance.

There are correspondingly two ways to read them out remotely. Both
require that your remote machine can reach `10.0.0.11` over the
network.

---

## Mode A — direct mongo access (`load_local`)

Your remote machine opens a TCP connection straight to `mongod` on the
NAS and runs the whole pipeline (shot loading, picture resolution,
`extract_fn`, cache read/write) on its own CPU. Use this when:

- you want to iterate on a custom `process_fn` / `link_resolver` (these
  cannot be serialized over RPC and are local-only),
- you want the freshest possible read from the extract cache without
  touching the processing server,
- the processing server is not running.

```python
import asyncio
from async_mongo import Options, load_local

opt = Options.m1(
    tweezer_pic_camera = "bottom",
    n_threads_consumer = 6,
)
results = asyncio.run(load_local(
    opt = opt,
    extract_fn_kwargs = {...},
    find_kwargs = {"filter": {...}},
))
```

Both raw and extract caches are read/written through the same
`AsyncMongoClient` connection. `mongod` must be reachable from your
machine — if it's firewalled, tunnel it:

```sh
ssh -L 27017:localhost:27017 m1-admin@10.0.0.11
# then point Options at mongo_host="localhost"
```

---

## Mode B — through the processing server (`load_remote`)

The NAS runs `async-mongo-serve`, a long-lived RPC + TCP-stream server
that owns the loading/resolution/processing pipeline. Your remote
machine sends an RPC `start(opts, extract_fn_kwargs, find_kwargs)`,
opens a streaming TCP connection, and receives length-prefixed pickled
result documents as they're produced. Use this when:

- the link from your machine to the NAS is much slower than the NAS's
  link to itself (the processing server keeps picture traffic on the
  NAS and only streams the much smaller extracted results to you),
- you want CPU work to happen on the NAS rather than on your laptop.

```python
import asyncio
from async_mongo import Options, load_remote

opt = Options.m1(
    tweezer_pic_camera = "bottom",
    # rpc_host defaults to "10.0.0.11"; rpc_port=5000, stream_port=5001
)
results = asyncio.run(load_remote(
    opt = opt,
    extract_fn_kwargs = {...},
    find_kwargs = {"filter": {...}},
))
```

Note that `opt.link_resolver` and `opt.process_fn` must be `None` in
this mode (they're not RPC-serializable); only the built-in
`extract_fn_factory="tweezers"` is supported server-side.

---

## Starting and operating the processing server on the NAS

```sh
ssh m1-admin@10.0.0.11
tmux new -s async-mongo          # or: tmux attach -t async-mongo
async-mongo-serve                # add --rpc-port / --stream-port to override
# detach with Ctrl-b d; the server keeps running.
```

Useful flags:

```sh
async-mongo-serve \
    --rpc-bind     0.0.0.0 \
    --rpc-port     5000 \
    --stream-bind  0.0.0.0 \
    --stream-port  5001 \
    --log-file     ~/.async-mongo/server.log
```

### Logs and debugging

`async-mongo-serve` writes structured logs (custom messages plus every
exception that is **not** propagated back to the client over RPC —
including silently-swallowed asyncio task failures from the stream
handler and the inactivity aborter) to two sinks simultaneously:

- the file passed to `--log-file` (default
  `~/.async-mongo/server.log`),
- stderr of the running process — visible to anyone attached to the
  same tmux session.

On every start, the previous log file is preserved as
`<log_file>.previous` (any older `.previous` is overwritten), so you
can compare the current run against the immediately preceding one.

To watch the server live:

```sh
ssh m1-admin@10.0.0.11
tmux attach -t async-mongo       # share the operator's terminal
# or, without tmux:
tail -f ~/.async-mongo/server.log
# previous run's log:
less   ~/.async-mongo/server.log.previous
```
