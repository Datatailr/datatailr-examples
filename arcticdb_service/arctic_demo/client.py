"""Pandas interface for the template service."""

import os
import re

import pandas as pd
import requests

from arctic_demo.settings import instance_name


def _name(value):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,99}", value):
        raise ValueError(f"Invalid library or symbol name: {value!r}")
    return value


class ArcticClient:
    def __init__(self, *, local=False):
        self.session = requests.Session()
        # Authenticate each job-to-job request on a fresh platform connection.
        self.session.headers["Connection"] = "close"
        if local:
            self.url = "http://127.0.0.1:8100/"
        elif os.environ.get("DATATAILR_JOB_NAME"):
            name = os.getenv("ARCTIC_SERVICE") or instance_name()
            self.url = f"http://{_name(name)}/"
        else:
            from datatailr._remote_client.utils import Config

            config = Config.load()
            base = config.get_base_url().rstrip("/")
            if not base.startswith("https://"):
                raise ValueError("Use an HTTPS Datatailr CLI login")
            self.url = f"{base}/job/dev/{instance_name()}/"
            self.session.cookies.set("X-Datatailr-Oidc-Data", config.get_jwt_cookie(), secure=True)

    def _request(self, path, **kwargs):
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
