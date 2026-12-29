"""Files in a Volume, through Nova's gateway as the signed-in person (stardelt/stardelt#47).

    import stardelt

    landing = stardelt.volume("landing")
    landing.ls()                                       # the root: dicts with path (and size, lastModified for files)
    landing.ls("raw/")                                 # one folder; a folder's path ends with "/"
    data = landing.read("sample-orders.csv")           # bytes
    orders = landing.read_csv("sample-orders.csv")     # a pandas DataFrame
    landing.write("out/orders.csv", orders.to_csv(index=False), overwrite=True)
    with landing.open("out/notes.txt", "w") as f:
        f.write("hello")

No storage credential is involved: every call is a Nova request with the person's token
(``stardelt._token``), and Nova checks the Volume's grants. A refusal is one sentence that
names the volume and the verb.
"""

from __future__ import annotations

import io
from urllib.parse import quote

from stardelt.api import Client, StardeltApiError


class Volume:
    """One Volume, by name. ``client`` defaults to a ``stardelt.api.Client`` that acts as the signed-in person."""

    def __init__(self, name, client=None):
        if not name or "/" in name:
            raise ValueError(f"a volume name is not empty and has no '/': {name!r}")
        self.name = name
        self._client = client or Client()

    def __repr__(self):
        return f"Volume({self.name!r})"

    def _base(self):
        return f"/api/volumes/{quote(self.name, safe='')}"

    def _file_url(self, path):
        clean = (path or "").lstrip("/")
        if not clean or clean.endswith("/"):
            raise ValueError(f"a file path names a file, not a folder: {path!r}")
        return f"{self._base()}/files/{quote(clean, safe='/')}"

    def _send(self, method, url, verb, **kwargs):
        try:
            return self._client._request(method, url, **kwargs)
        except StardeltApiError as error:
            if error.status == 403:
                raise PermissionError(f"you may not {verb} volume {self.name!r}: {error.message}") from None
            if error.status == 404:
                raise FileNotFoundError(f"volume {self.name!r}: {error.message}") from None
            if error.status == 409:
                raise FileExistsError(f"volume {self.name!r}: {error.message}") from None
            raise

    def ls(self, prefix=""):
        """Every folder and file directly under ``prefix`` (``""`` is the root; a folder prefix ends with ``/``),
        following the cursor to the end. Folders come first as ``{"path": "raw/"}``; files are
        ``{"path", "size", "lastModified"}``. Paths are relative to the volume."""
        entries, cursor = [], None
        while True:
            params = {"prefix": prefix}
            if cursor:
                params["cursor"] = cursor
            page = self._send("GET", f"{self._base()}/list", "read", params=params).json()
            entries.extend({"path": folder} for folder in page.get("folders") or [])
            entries.extend(page.get("files") or [])
            cursor = page.get("nextCursor")
            if not cursor:
                return entries

    def read(self, path):
        """The file's bytes."""
        return self._send("GET", self._file_url(path), "read").content

    def read_csv(self, path, **kwargs):
        """The file parsed by ``pandas.read_csv``; keyword arguments go to it."""
        import pandas as pd

        return pd.read_csv(io.BytesIO(self.read(path)), **kwargs)

    def write(self, path, data, overwrite=False):
        """Write ``data`` (bytes, or text as UTF-8) to ``path``. A file already there is replaced only with
        ``overwrite=True``; otherwise ``FileExistsError``."""
        if isinstance(data, str):
            data = data.encode("utf-8")
        kwargs = {"data": data, "headers": {"Content-Type": "application/octet-stream"}}
        if overwrite:
            kwargs["params"] = {"overwrite": "true"}
        self._send("PUT", self._file_url(path), "write", **kwargs)

    def move(self, from_path, to_path, overwrite=False):
        """Rename or move a file, or a folder when both paths end with ``/``. An existing destination is
        replaced only with ``overwrite=True``; otherwise ``FileExistsError``. Returns the answered
        ``{"from", "to", "moved": [...]}``."""
        body = {"from": from_path, "to": to_path}
        if overwrite:
            body["overwrite"] = True
        return self._send("POST", f"{self._base()}/move", "write", json=body).json()

    def open(self, path, mode="rb", overwrite=False):
        """A file object: ``rb``/``r`` read the file now; ``wb``/``w`` upload it when closed (``overwrite`` as in ``write``)."""
        if mode == "rb":
            return io.BytesIO(self.read(path))
        if mode == "r":
            return io.StringIO(self.read(path).decode("utf-8"))
        if mode in ("wb", "w"):
            self._file_url(path)  # refuse a bad path before anything is written
            return _Upload(self, path, text=mode == "w", overwrite=overwrite)
        raise ValueError(f"mode is 'rb', 'r', 'wb' or 'w', not {mode!r}")


class _Upload:
    """What ``open(path, "w")`` returns: a buffer that is written to the volume once, on close."""

    def __init__(self, volume, path, text, overwrite):
        self._volume = volume
        self._path = path
        self._overwrite = overwrite
        self._buffer = io.StringIO() if text else io.BytesIO()

    def write(self, data):
        return self._buffer.write(data)

    def close(self):
        if self._buffer is None:
            return
        data, self._buffer = self._buffer.getvalue(), None
        self._volume.write(self._path, data, overwrite=self._overwrite)

    def __enter__(self):
        return self

    def __exit__(self, kind, value, traceback):
        if kind is None:
            self.close()
        else:
            self._buffer = None  # an error inside the block uploads nothing
        return False
