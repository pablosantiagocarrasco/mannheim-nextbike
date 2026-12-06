"""
gbfs_common.py — shared GBFS client, geography and zone helpers.

Used by both poller.py (continuous ingestion) and check_live.py (one-off
sanity check). Standard library + `requests` only.

Facts about the VRNnextbike feed that this module relies on (verified live
on 2026-12-06, feed version "2.3", ttl 60 s):

* `system_regions.json` gives every station a `region_id`. The ones we care
  about: 195 = Mannheim, 266 = Ludwigshafen, 194 = Heidelberg. The operator's
  own region assignment is far more reliable than a bounding box, because a
  Mannheim bbox inevitably swallows half of Ludwigshafen across the Rhine.
* `free_bike_status.json` lists *every* bike, docked or not. Docked bikes
  carry a `station_id`; free-floating bikes (a few dozen) do not, so we give
  them the region of the nearest station (within MAX_NEAREST_STATION_M).
* `bike_id` is an opaque 32-char token. GBFS >= 2.1 requires feeds to rotate
  it after each rental, so the *same* id normally never reappears after a
  trip. See poller.py for how trip inference copes with that.
"""

from __future__ import annotations

import logging
import math
import time
from dataclasses import dataclass, field
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

log = logging.getLogger("gbfs")

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------

GBFS_DISCOVERY_URL = "https://gbfs.nextbike.net/maps/gbfs/v2/nextbike_vn/gbfs.json"
PREFERRED_LANGUAGES = ("en", "de")  # feed content is identical; names differ
USER_AGENT = "mannheim-mobility-research/0.1 (+python-requests)"
HTTP_TIMEOUT_S = (5, 20)  # (connect, read)

# Region ids from system_regions.json. HOME is the city we analyse; the
# others are tracked so cross-Rhine / cross-border flows can be flagged.
HOME_REGION_ID = "195"  # Mannheim
STUDY_REGION_IDS = {
    "195": "mannheim",
    "266": "ludwigshafen",
    "194": "heidelberg",
}

# Rough Mannheim bounding box (lat_min, lon_min, lat_max, lon_max). Only used
# as a fallback / sanity check: it overlaps Ludwigshafen west of the Rhine,
# so zone assignment uses region_id first.
MANNHEIM_BBOX = (49.405, 8.405, 49.595, 8.595)

# Free-floating bikes get the region of the nearest station within this
# distance; beyond it they are zone "other".
MAX_NEAREST_STATION_M = 2_000


# --------------------------------------------------------------------------
# Geometry
# --------------------------------------------------------------------------

def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in metres. Accurate to <0.5 % at city scale."""
    r = 6_371_008.8
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def in_bbox(lat: float, lon: float, bbox=MANNHEIM_BBOX) -> bool:
    lat_min, lon_min, lat_max, lon_max = bbox
    return lat_min <= lat <= lat_max and lon_min <= lon <= lon_max


# --------------------------------------------------------------------------
# HTTP client with retries, backoff and Retry-After support
# --------------------------------------------------------------------------

def make_session() -> requests.Session:
    """A requests session that retries transient failures politely.

    * 429 / 5xx and connection errors are retried with exponential backoff
      (1 s, 2 s, 4 s, 8 s ...), honouring a server `Retry-After` header.
    * Only GET is used, so retries are always safe.
    """
    retry = Retry(
        total=5,
        connect=5,
        read=3,
        status=5,
        backoff_factor=1.0,
        backoff_max=60,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET"}),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    s = requests.Session()
    s.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})
    adapter = HTTPAdapter(max_retries=retry, pool_connections=4, pool_maxsize=4)
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    return s


class FeedError(RuntimeError):
    """Raised when a feed is unreachable or structurally invalid."""


def fetch_json(session: requests.Session, url: str) -> dict[str, Any]:
    try:
        resp = session.get(url, timeout=HTTP_TIMEOUT_S)
    except requests.RequestException as exc:
        raise FeedError(f"GET {url} failed: {exc}") from exc
    if resp.status_code != 200:
        raise FeedError(f"GET {url} -> HTTP {resp.status_code}")
    try:
        payload = resp.json()
    except ValueError as exc:
        raise FeedError(f"GET {url}: invalid JSON") from exc
    if not isinstance(payload, dict) or "data" not in payload:
        raise FeedError(f"GET {url}: missing 'data' key")
    return payload


@dataclass
class GBFSClient:
    """Discovers feed URLs from gbfs.json and fetches individual feeds."""

    discovery_url: str = GBFS_DISCOVERY_URL
    rediscover_every_s: int = 3600
    session: requests.Session = field(default_factory=make_session)
    feed_urls: dict[str, str] = field(default_factory=dict)
    version: str | None = None
    _discovered_at: float = 0.0

    def discover(self, force: bool = False) -> None:
        if not force and self.feed_urls and time.time() - self._discovered_at < self.rediscover_every_s:
            return
        payload = fetch_json(self.session, self.discovery_url)
        self.version = payload.get("version")
        langs = payload["data"]
        lang = next((l for l in PREFERRED_LANGUAGES if l in langs), next(iter(langs)))
        self.feed_urls = {f["name"]: f["url"] for f in langs[lang]["feeds"]}
        self._discovered_at = time.time()
        if self.version and not self.version.startswith("2."):
            # v3 renames free_bike_status -> vehicle_status and changes
            # semantics; fail loudly instead of silently mis-parsing.
            log.warning("Feed reports GBFS version %s; this code targets v2.x", self.version)
        log.info("Discovered %d feeds (GBFS %s, lang=%s)", len(self.feed_urls), self.version, lang)

    def get(self, name: str) -> dict[str, Any]:
        self.discover()
        if name not in self.feed_urls:
            raise FeedError(f"Feed '{name}' not advertised in gbfs.json")
        return fetch_json(self.session, self.feed_urls[name])


# --------------------------------------------------------------------------
# Zones
# --------------------------------------------------------------------------

@dataclass
class ZoneIndex:
    """Maps stations and points to zone slugs ('mannheim', 'ludwigshafen', ...)."""

    region_names: dict[str, str]            # region_id -> human name
    station_region: dict[str, str]          # station_id -> region_id
    station_coords: list[tuple[str, float, float]]  # (station_id, lat, lon)

    @classmethod
    def build(cls, station_information: dict, system_regions: dict | None) -> "ZoneIndex":
        names = {}
        if system_regions:
            names = {r["region_id"]: r["name"] for r in system_regions["data"].get("regions", [])}
        st = station_information["data"]["stations"]
        return cls(
            region_names=names,
            station_region={s["station_id"]: str(s.get("region_id") or "") for s in st},
            station_coords=[(s["station_id"], s["lat"], s["lon"]) for s in st],
        )

    @staticmethod
    def zone_for_region(region_id: str | None) -> str:
        return STUDY_REGION_IDS.get(region_id or "", "other")

    def nearest_station(self, lat: float, lon: float) -> tuple[str | None, float]:
        best_id, best_d = None, float("inf")
        for sid, slat, slon in self.station_coords:
            # cheap pre-filter (~0.03 deg ~ 2-3 km) before the haversine
            if abs(slat - lat) > 0.03 or abs(slon - lon) > 0.045:
                continue
            d = haversine_m(lat, lon, slat, slon)
            if d < best_d:
                best_id, best_d = sid, d
        return best_id, best_d

    def region_for_bike(self, bike: dict) -> str | None:
        sid = bike.get("station_id")
        if sid and sid in self.station_region:
            return self.station_region[sid]
        near, d = self.nearest_station(bike["lat"], bike["lon"])
        if near is not None and d <= MAX_NEAREST_STATION_M:
            return self.station_region.get(near)
        return None

    def zone_for_bike(self, bike: dict) -> str:
        return self.zone_for_region(self.region_for_bike(bike))
