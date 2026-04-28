# Docker deployment on the lab NAS

This directory contains everything needed to run `async-mongo-serve`
inside a Docker container on the lab's Synology RS3621RPxs.

## Layout

The deployment lives in a single location on the NAS. The
recommendation is `/volume1/docker/async-mongo`, but nothing in the
configuration depends on that path — you can clone anywhere.

The repo root is bind-mounted into the container at
`/workspace/async-mongo`, so source edits made on the host (or inside
the container) are visible immediately on the other side.

`docker/` (this directory) is the Compose project root. All
`docker-compose ...` commands are run from here. There are only two
configuration files — `Dockerfile` (image build) and `compose.yaml`
(runtime). The container's start command lives inline in `compose.yaml`.

## Persistence model

Heavy dependencies (numba/llvmlite, scikit-image, numpy, pymongo,
sipyco, ...) are baked into the Docker image during
`docker-compose build`. The package source lives on the host
filesystem and is bind-mounted in. On every container start, the
container's start command re-runs `pip install -e . --no-deps`, which
is essentially free — it just re-registers the editable install and
the `async-mongo-serve` entry-point shim. This metadata lives in the
image's `site-packages`, which is why it must be re-registered on
every container creation.

Force-recreating the container therefore preserves all installed
libraries: they live in the image, not in the container.

## First-time setup

1. Clone the repo on the NAS:

   ```bash
   sudo mkdir -p /volume1/docker
   cd /volume1/docker
   sudo git clone <repo URL> async-mongo
   ```

2. Build the image and start the container:

   ```bash
   cd /volume1/docker/async-mongo/docker
   sudo docker-compose build
   sudo docker-compose up -d
   sudo tail -f logs/server.log
   ```

The first build takes a few minutes (numba/llvmlite + scikit-image are
the slow ones); subsequent rebuilds without dependency changes reuse
cached layers and finish in seconds.

## Update workflows

### Source-only changes (most common)

Code changes to the package only — no `pyproject.toml` edits, no
`docker/*` edits.

```bash
cd /volume1/docker/async-mongo
sudo git pull
cd docker
sudo docker-compose restart
```

The bind mount makes the new source visible immediately; the restart
is needed because the running server holds the old code in memory.

### Changes to `docker/compose.yaml`

```bash
cd /volume1/docker/async-mongo
sudo git pull
cd docker
sudo docker-compose up -d
```

`up -d` re-reads `compose.yaml` and recreates the container if any of
its config changed. No image rebuild is needed.

### Changes to `docker/Dockerfile`

```bash
cd /volume1/docker/async-mongo
sudo git pull
cd docker
sudo docker-compose up -d --build
```

The `--build` flag forces an image rebuild so Dockerfile changes take
effect.

### Changes to `pyproject.toml` dependencies

When a dependency is added or its version constraint changes, the
corresponding `pip install ...` line in `Dockerfile` should already
have been updated in the same commit. On the NAS:

```bash
cd /volume1/docker/async-mongo
sudo git pull
cd docker
sudo docker-compose build --no-cache
sudo docker-compose up -d --force-recreate
```

The `--no-cache` flag is essential: without it, the cached
`pip install` layer would be reused and the new dependency would
silently never get installed.

## Common operations

| Action                                  | Command                                                    |
|-----------------------------------------|------------------------------------------------------------|
| Start (detached)                        | `sudo docker-compose up -d`                                |
| Stop and remove the container           | `sudo docker-compose down`                                 |
| Restart the server (keep container)     | `sudo docker-compose restart`                              |
| Recreate the container (keep image)     | `sudo docker-compose up -d --force-recreate`               |
| View live server logs                   | `sudo tail -f /volume1/docker/async-mongo/docker/logs/server.log` |
| View container output (startup, pip)    | `sudo docker-compose logs -f`                              |
| Shell inside the container              | `sudo docker-compose exec async-mongo-server bash`         |
| Inspect installed package versions      | `sudo docker-compose exec async-mongo-server pip list`     |
| Force a clean image rebuild             | `sudo docker-compose build --no-cache`                     |

## Sanity checks

After bringing the stack up, verify Mongo connectivity from inside the
container:

```bash
sudo docker-compose exec async-mongo-server \
    python -c "from pymongo import MongoClient; \
               print(MongoClient('mongodb://localhost:27017/').server_info()['version'])"
```

Should print the MongoDB server version. Use `localhost:27017` for the
m1 mongo and `localhost:28017` for the cryo mongo (the NAS hosts both
locally; the lab-network IPs `10.0.0.10` and `10.0.0.11` are two of
the NAS's ethernet controllers and reach either port from off-NAS
hosts). If it hangs, check that the container is on host networking
(`network_mode: host` in `compose.yaml`) and that the corresponding
Mongo container is actually listening on that port.

To confirm the editable install registered correctly:

```bash
sudo docker-compose exec async-mongo-server pip show async_mongo
```

Should report `Location: /workspace/async-mongo` (i.e. the bind mount,
not a copy in site-packages).

## Repository hygiene

Add the following at the repo root's `.gitignore`:

```
# Docker runtime artifacts
docker/numba-cache/
docker/logs/
```

The numba JIT cache lives at `docker/numba-cache/` (mounted at
`/workspace/async-mongo/docker/numba-cache` inside the container) and
persists across container restarts so JIT warmup happens once.

Server logs live at `docker/logs/server.log` (with the previous run
preserved as `docker/logs/server.log.previous`); `DEFAULT_LOG_PATH` in
`async_mongo/remote/logging.py` resolves there relative to the repo
root, so they land on the host bind mount instead of in the ephemeral
container filesystem and survive `--force-recreate`.

Standard Python noise (`__pycache__/`, `*.egg-info/`, `*.pyc`) should
already be covered by the repo-wide `.gitignore`.

## Networking note

`network_mode: host` means published ports in `compose.yaml` are
ignored — the server binds directly to the NAS's network namespace.
If you ever switch to a bridge network, add a `ports:` block.
