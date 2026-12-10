"""Fetch a bundle's dbt project archive into the pod, check its sha256 and unpack it (#1894 C).

The worker signs one GET of the pinned object version and hands the pod only that URL
(``DBT_PROJECT_URL``) and the sha256 the pipeline pins (``DBT_PROJECT_SHA256``). This script
downloads at most ``MAX_ARCHIVE_BYTES``, refuses bytes whose sha256 differs from the pin, and
unpacks into ``PROJECT_DIR`` only regular files and directories under relative paths: no
absolute path, no ``..``, no link, no device, at most ``MAX_MEMBERS`` members and
``MAX_UNPACKED_BYTES`` bytes — the limits of the bundle packer (``python/stardelt/bundle.py``).

A failure prints one sentence to stderr and exits 2. The URL is a credential and never appears
in a message. Standard library only: the image's system Python runs it.
"""
import hashlib
import os
import sys
import tarfile
import urllib.error
import urllib.request
from pathlib import PurePosixPath

PROJECT_DIR = "/tmp/dbt-project"
ARCHIVE_PATH = "/tmp/dbt-project.tar.gz"
MAX_ARCHIVE_BYTES = 20 * 1024 * 1024
MAX_MEMBERS = 1000
MAX_UNPACKED_BYTES = 200 * 1024 * 1024


class FetchError(Exception):
    """The archive cannot be used; the message is one sentence without the URL."""


def download(url, dest, limit=None):
    """Stream the archive behind ``url`` into ``dest``; return the sha256 of its bytes."""
    limit = MAX_ARCHIVE_BYTES if limit is None else limit
    digest = hashlib.sha256()
    size = 0
    try:
        with urllib.request.urlopen(url, timeout=60) as response, open(dest, "wb") as out:
            while True:
                chunk = response.read(64 * 1024)
                if not chunk:
                    break
                size += len(chunk)
                if size > limit:
                    raise FetchError(f"the dbt project archive is bigger than {limit} bytes")
                digest.update(chunk)
                out.write(chunk)
    except urllib.error.HTTPError as exc:
        raise FetchError(f"the dbt project archive could not be fetched (HTTP {exc.code})") from None
    except (urllib.error.URLError, OSError) as exc:
        raise FetchError(f"the dbt project archive could not be fetched ({type(exc).__name__})") from None
    return digest.hexdigest()


def check_members(members):
    """Refuse an archive member that is not a plain relative file or directory, or too much of them."""
    if len(members) > MAX_MEMBERS:
        raise FetchError(f"the dbt project archive has more than {MAX_MEMBERS} entries")
    total = 0
    for member in members:
        path = PurePosixPath(member.name)
        if path.is_absolute() or ".." in path.parts or "\\" in member.name or not member.name:
            raise FetchError(f"the dbt project archive has an unsafe path: {member.name!r}")
        if not (member.isfile() or member.isdir()):
            raise FetchError(f"the dbt project archive may hold only files and directories: {member.name!r}")
        total += member.size
        if total > MAX_UNPACKED_BYTES:
            raise FetchError(f"the dbt project unpacks to more than {MAX_UNPACKED_BYTES} bytes")


def unpack(archive, dest):
    """Unpack ``archive`` (a ``.tar.gz``) into ``dest`` after ``check_members``; ``dbt_project.yml`` must be there."""
    try:
        with tarfile.open(archive, mode="r:gz") as tar:
            members = tar.getmembers()
            check_members(members)
            os.makedirs(dest, exist_ok=False)
            tar.extractall(dest, members=members, filter="data")
    except (tarfile.TarError, EOFError, OSError) as exc:
        raise FetchError(f"the dbt project archive cannot be unpacked ({type(exc).__name__})") from None
    if not os.path.isfile(os.path.join(dest, "dbt_project.yml")):
        raise FetchError("the dbt project archive has no dbt_project.yml at its top")
    if not os.path.isfile(os.path.join(dest, "profiles.yml")):
        raise FetchError("the dbt project archive has no profiles.yml at its top")


def main(environ=os.environ, archive=ARCHIVE_PATH, dest=PROJECT_DIR):
    """Fetch, check and unpack; 0 on success, 2 with one sentence on stderr otherwise."""
    url = environ.get("DBT_PROJECT_URL", "").strip()
    pinned = environ.get("DBT_PROJECT_SHA256", "").strip()
    try:
        if not url or not pinned:
            raise FetchError("DBT_PROJECT_URL and DBT_PROJECT_SHA256 must both be set")
        actual = download(url, archive)
        if actual != pinned:
            raise FetchError(
                f"the dbt project archive has sha256 {actual}, but the pipeline pins {pinned}"
            )
        unpack(archive, dest)
    except FetchError as exc:
        print(f"stardelt-dbt: {exc}", file=sys.stderr)
        return 2
    finally:
        try:
            os.unlink(archive)
        except OSError:
            pass
    print(f"stardelt-dbt: dbt project archive {pinned[:12]} unpacked into {dest}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
