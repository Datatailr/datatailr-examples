"""Pandas interface for the template service."""

import os
import re

import pandas as pd
import requests

from arctic_demo.settings import ENVIRONMENTS, instance_name


def _name(value):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,99}", value):
        raise ValueError(f"Invalid library or symbol name: {value!r}")
    return value


class ArcticClient:
    def __init__(self, *, local=False, service=None, environment=None):
        self.session = requests.Session()
        self.session.headers["Connection"] = "close"
        self.read_only = False
        if local:
            if service or environment:
                raise ValueError("Local mode cannot target a deployed service")
            self.url = "http://127.0.0.1:8100/"
            return

        name = _name(service or os.getenv("ARCTIC_SERVICE") or instance_name())
        internal = bool(os.getenv("DATATAILR_JOB_NAME"))
        current = os.getenv("DATATAILR_JOB_ENVIRONMENT", "dev")
        target = environment or current
        if target not in ENVIRONMENTS:
            raise ValueError("Choose dev, pre or prod")
        if internal and target == current:
            self.url = f"http://{name}/"
            return

        # An explicit cross-environment read needs its own authorized HTTPS CLI session.
        # Never fall back to a same-named local job when that session is unavailable.
        self.read_only = target != current
        from datatailr._remote_client.utils import Config

        config = Config.load()
        base = config.get_base_url().rstrip("/")
        if not base.startswith("https://"):
            raise ValueError("Use an HTTPS Datatailr CLI login")
        self.url = f"{base}/job/{target}/{name}/"
        self.session.cookies.set("X-Datatailr-Oidc-Data", config.get_jwt_cookie(), secure=True)

    def _request(self, path, **kwargs):
        if self.read_only and "json" in kwargs:
            raise PermissionError("Cross-environment clients are read-only")
        response = self.session.request(
            "POST" if "json" in kwargs else "GET",
            self.url + path,
            timeout=120,
            allow_redirects=False,
            **kwargs,
        )
        if response.is_redirect:
            raise RuntimeError("Check your Datatailr login and service name")
        response.raise_for_status()
        return response.json()

    def libraries(self):
        return self._request("")["libraries"]

    def symbols(self, library):
        return self._request(f"libraries/{_name(library)}")

    def read_page(self, library, symbol, *, version=None, page=0):
        """Return a JSON preview, counting pages from the most recent rows."""
        return self._request(
            f"libraries/{_name(library)}/{_name(symbol)}",
            params={"version": version, "page": page},
        )

    def read(self, library, symbol, *, version=None, start=None, end=None):
        data = self._request(
            f"libraries/{_name(library)}/{_name(symbol)}",
            params={"version": version, "start": start, "end": end},
        )
        frame = pd.DataFrame(data["rows"], columns=data["columns"])
        frame["ts"] = pd.to_datetime(frame["ts"], utc=True, format="ISO8601")
        frame = frame.set_index("ts")
        frame.attrs.update(library=library, symbol=symbol, version=data["version"])
        return frame

    def write(self, library, symbol, frame, *, mode="create"):
        if not isinstance(frame.index, pd.DatetimeIndex) or frame.index.tz is None:
            raise ValueError("Use a timezone-aware DatetimeIndex")
        if not frame.columns.is_unique or not all(isinstance(c, str) for c in frame.columns):
            raise ValueError("Columns must have distinct string names")
        rows = frame.copy()
        rows.insert(0, "ts", [ts.isoformat() for ts in frame.index])
        records = rows.astype(object).where(rows.notna(), None).to_dict("records")
        return self._request(
            f"libraries/{_name(library)}/{_name(symbol)}", params={"mode": mode}, json={"rows": records}
        )

    def write_partitions(self, library, symbol, partitions, *, keys, mode="create"):
        """Combine parallel results for one symbol in one ordered, versioned commit."""
        parts = list(partitions)
        if not parts or not keys or isinstance(keys, str):
            raise ValueError("Provide partitions and a list of key columns")
        for part in parts:
            if not isinstance(part.index, pd.DatetimeIndex) or part.index.tz is None:
                raise ValueError("Partitions require timezone-aware timestamps")
            if not part.columns.equals(parts[0].columns):
                raise ValueError("Partition columns must match")
        if sum(map(len, parts)) > 50000:
            raise ValueError("Split large writes by symbol or disjoint time windows")
        frame = pd.concat([part.tz_convert("UTC") for part in parts]).sort_index(kind="stable")
        if (
            frame[list(keys)].isna().any().any()
            or frame.set_index(list(keys), append=True).index.has_duplicates
        ):
            raise ValueError("Partition keys must be non-null and unique within each timestamp")
        return self.write(library, symbol, frame, mode=mode)

    def retain_live(self, *, apply=False, libraries=None):
        """Preview the service's seven-day policy or apply it as the owner."""
        return self._request("retention", json={"apply": apply, "libraries": libraries})
