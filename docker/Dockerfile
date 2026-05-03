FROM python:3.14-slim

# git is needed by pip to fetch the sipyco git+https dependency.
# build-essential is a safety net for any source-only wheels.
# procps gives ps/pstree/top for inspecting the
# rpc_server → forkserver-helper → child-N process tree.
RUN apt-get update && apt-get install -y --no-install-recommends \
        git \
        build-essential \
        ca-certificates \
        procps \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir --upgrade pip

# Bake all runtime deps from pyproject.toml (incl. the [remote] extra)
# into the image. numba >= 0.65 is the first release with cp314 wheels.
#
# IMPORTANT: keep this list in sync with pyproject.toml. When a
# dependency is added or changed there, mirror it here and rebuild the
# image with `docker compose build --no-cache`.
RUN pip install --no-cache-dir \
        "numba>=0.65" \
        numpy \
        pymongo \
        scikit-image \
        setuptools \
        tqdm \
        "sipyco @ git+https://git.m-labs.hk/M-Labs/sipyco.git"

# WORKDIR is /workspace/async-mongo, which is also where the bind mount
# from compose.yml lands. The image-time directory is empty and gets
# masked by the bind mount at runtime.
WORKDIR /workspace/async-mongo

# No ENTRYPOINT or CMD: the start command is supplied by compose.yml.
# It re-registers the editable install (whose metadata lives in the
# image's site-packages and is wiped on --force-recreate) and execs
# async-mongo-serve.