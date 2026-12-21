"""`stardelt setup vscode`: the kernelspec that runs a notebook as you, on your laptop.

The written `kernel.json` starts `python -m stardelt.kernel` and carries the Nova address and the
Spark Connect endpoint in its `env`; the token stays a placeholder, because the kernel resolves the
stored sign-in itself — nothing secret is written here.
"""

import json
import re
import sys
from pathlib import Path

from stardelt import login

TOKEN_PLACEHOLDER = "__TOKEN__"


def data_dir(environ):
    """Jupyter's data directory: `$JUPYTER_DATA_DIR`, else `$XDG_DATA_HOME/jupyter`, else `$HOME/.local/share/jupyter`."""
    if environ.get("JUPYTER_DATA_DIR"):
        return Path(environ["JUPYTER_DATA_DIR"])
    if environ.get("XDG_DATA_HOME"):
        return Path(environ["XDG_DATA_HOME"]) / "jupyter"
    if environ.get("HOME"):
        return Path(environ["HOME"]) / ".local" / "share" / "jupyter"
    raise ValueError("no data directory: set JUPYTER_DATA_DIR or XDG_DATA_HOME")


def nova_host(environ, host=None):
    """Nova's address: the argument, else `$STARDELT_NOVA_URL`, else the host of the stored sign-in."""
    address = host or environ.get("STARDELT_NOVA_URL")
    if not address:
        stored = login.load(environ)
        address = (stored or {}).get("host")
    if not address:
        raise ValueError("no Nova address: pass --host, or run `stardelt --host https://<nova> login`")
    return address.rstrip("/")


def spark_host(nova, override=None, cluster=None):
    """The Spark Connect host: the argument; else `spark-<cluster>.<Nova's domain>`, which needs a cluster.

    A group `SparkCluster` gets its own public front from the operator, named for the cluster
    (stardelt/stardelt#2677, the decision on stardelt/stardelt#1826): `spark-<cluster>.<domain>`.

    `cli.py` `setup vscode` resolves the caller's default cluster first, so this branch is for
    library callers, who must pass `cluster` or `override`.
    """
    if override:
        return override.rstrip("/")
    if not cluster:
        raise ValueError(
            "a Spark Connect host needs a cluster: each group's SparkCluster has its own front, spark-<cluster>.<domain>"
        )
    hostname = nova.split("://", 1)[-1].split("/", 1)[0]
    if hostname.startswith("nova."):
        hostname = hostname[len("nova.") :]
    return f"spark-{cluster}.{hostname}"


_spark_host_of = spark_host  # `install()` takes a parameter of that name, so it cannot call it directly


def remote_for(spark):
    """The `SPARK_REMOTE` value the kernel starts from; the token placeholder is resolved when a session opens."""
    return f"sc://{spark}:443/;use_ssl=true;token={TOKEN_PLACEHOLDER}"


def name_for(nova, cluster=None):
    """The kernelspec's directory name: `stardelt-` plus Nova's hostname, or `stardelt-<cluster>-<hostname>`, with everything else as `-`."""
    hostname = nova.split("://", 1)[-1].split("/", 1)[0]
    stem = f"{cluster}-{hostname}" if cluster else hostname
    return "stardelt-" + re.sub(r"[^a-z0-9]+", "-", stem.lower()).strip("-")


def check_cluster(cluster):
    """A `SparkCluster` name is a Kubernetes name: lowercase letters, digits and `-`, not at either end."""
    if not re.fullmatch(r"[a-z0-9]([-a-z0-9]*[a-z0-9])?", cluster or ""):
        raise ValueError(f"not a Spark cluster name: {cluster!r} (lowercase letters, digits and -, not at either end)")
    return cluster


def install(environ, host=None, spark_host=None, cluster=None):
    """Write the kernelspec and return the path of its `kernel.json`."""
    nova = nova_host(environ, host)
    cluster = check_cluster(cluster) if cluster else None
    hostname = nova.split("://", 1)[-1].split("/", 1)[0]
    spark = _spark_host_of(nova, spark_host, cluster)
    display = f"stardelt — {cluster} on {hostname}" if cluster else f"stardelt — {hostname}"
    spec = {
        "argv": [sys.executable, "-m", "stardelt.kernel", "-f", "{connection_file}"],
        "display_name": display,
        "language": "python",
        "env": {"STARDELT_NOVA_URL": nova, "SPARK_REMOTE": remote_for(spark)},
    }
    path = data_dir(environ) / "kernels" / name_for(nova, cluster) / "kernel.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(spec, indent=2) + "\n")
    return path


def mcp_config_path(environ, workspace=None):
    """The VS Code `mcp.json`: the workspace's `.vscode/mcp.json`, else VS Code's user config."""
    if workspace:
        return Path(workspace) / ".vscode" / "mcp.json"
    if environ.get("VSCODE_USER_DIR"):
        return Path(environ["VSCODE_USER_DIR"]) / "mcp.json"
    config = environ.get("XDG_CONFIG_HOME") or Path(environ["HOME"]) / ".config"
    return Path(config) / "Code" / "User" / "mcp.json"


def install_mcp(environ, host=None, workspace=None, mcp_url=False):
    """Write VS Code's `mcp.json` entry for stardelt and return its path; no secret is written."""
    nova = nova_host(environ, host)
    if mcp_url:
        entry = {"type": "http", "url": f"{nova}/api/mcp"}
    else:
        entry = {
            "type": "stdio",
            "command": sys.executable,
            "args": ["-m", "stardelt", "mcp"],
            "env": {"STARDELT_NOVA_URL": nova},
        }
    path = mcp_config_path(environ, workspace)
    data = {}
    if path.exists():
        try:
            data = json.loads(path.read_text())
        except ValueError as err:
            raise ValueError(f"{path} is not valid JSON: {err}") from err
    data.setdefault("servers", {})["stardelt"] = entry
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2) + "\n")
    return path
