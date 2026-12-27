"""Import a checksummed Tesla Solar History archive into InfluxDB 1.x."""
import argparse
import hashlib
import json
import math
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener
from zoneinfo import ZoneInfo

# Archive folder -> (Tesla field, InfluxDB measurement, field in kW or kWh).
SERIES = {
    "power": ("solar_power", "site_power", "Power"),
    "energy": ("solar_energy_exported", "site_energy", "DailyEnergy"),
}
BATCH = 4000
PACIFIC = ZoneInfo("America/Los_Angeles")
SITE_CLOCK = timezone(timedelta(hours=-8))


def interval_starts(power):
    """Align this site's fixed-offset interval ends without altering the raw field."""
    aligned = {}
    for second, value in power.items():
        day = datetime.fromtimestamp(second, SITE_CLOCK).date()
        midnight = datetime.combine(day, datetime.min.time(), PACIFIC)
        shift = midnight.utcoffset() - SITE_CLOCK.utcoffset(None)
        start = second - 900 - int(shift.total_seconds())
        # Four nighttime slots overlap after a spring clock change.
        if aligned.setdefault(start, value) != value:
            raise ValueError(f"Conflicting aligned readings at {start}")
    return aligned


def target(kind):
    if kind == "aligned":
        return SERIES["power"][1], "IntervalPower"
    return SERIES[kind][1:]


def load_archive(root):
    report = json.loads((root / "coverage.json").read_bytes())
    site = str(report["site_id"])
    if not site.isascii() or not site.isdecimal() or report["missing_files"]:
        raise ValueError("Expected a numeric site ID and a complete file manifest")
    # Current-day power can contain zero placeholders for future intervals.
    # The current monthly energy file also contains finalized previous days.
    cutoff = date.fromisoformat(report["through"])
    data = {kind: {} for kind in SERIES}
    files = set()
    for line in (root / "SHA256SUMS").read_text().splitlines():
        digest, name = line.split("  ", 1)
        kind, year, filename = Path(name).parts
        if kind not in SERIES or not year.isdigit() or not filename.endswith(".json"):
            raise ValueError(f"Unexpected manifest entry {name}")
        raw = (root / name).read_bytes()
        if name in files or hashlib.sha256(raw).hexdigest() != digest:
            raise ValueError(f"Invalid or repeated file {name}")
        files.add(name)
        rows = json.loads(raw)["response"].get("time_series") or []
        for row in rows:
            stamp = datetime.fromisoformat(row["timestamp"].replace("Z", "+00:00"))
            if stamp.utcoffset() is None or stamp.microsecond:
                raise ValueError(f"Expected offset-aware whole seconds in {name}")
            if stamp.date() >= cutoff:
                continue
            value = row[SERIES[kind][0]]
            if type(value) not in (int, float) or not math.isfinite(value):
                raise ValueError(f"Invalid reading at {stamp}")
            second = int(stamp.timestamp())
            if data[kind].setdefault(second, value / 1000) != value / 1000:
                raise ValueError(f"Conflicting {kind} readings at {stamp}")
    for kind, points in data.items():
        expected = report["counts"][kind + "_files"]
        if not points or sum(name.startswith(kind + "/") for name in files) != expected:
            raise ValueError(f"Missing {kind} data")
    data["aligned"] = interval_starts(data["power"])
    return site, data


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


class Influx:
    def __init__(self, url, database):
        self.url = url.rstrip("/")
        self.db = database
        self.opener = build_opener(NoRedirect)

    def request(self, path, params, body=None):
        url = self.url + path + "?" + urlencode(dict(db=self.db, **params))
        req = Request(url, data=body, headers={"Content-Type": "text/plain"})
        try:
            with self.opener.open(req, timeout=90) as response:
                return response.read()
        except HTTPError as e:
            # InfluxDB error bodies can echo line protocol, including the site ID.
            raise RuntimeError(f"InfluxDB HTTP {e.code} on {path}") from None

    def existing(self, site, kind, points):
        measurement, field = target(kind)
        query = (f'SELECT "{field}" FROM "{measurement}" '
                 f"WHERE \"source\" = 'tesla' AND \"site_id\" = '{site}' AND time >= {min(points)}s "
                 f"AND time <= {max(points)}s")
        result = json.loads(self.request("/query", {"q": query, "epoch": "ns"}))
        table = result["results"][0]
        if "error" in table:
            raise RuntimeError(f"InfluxDB query failed for {measurement}.{field}")
        present = set()
        for series in table.get("series", []):
            for ns, value in series["values"]:
                sec, remainder = divmod(ns, 1_000_000_000)
                if remainder or sec not in points:
                    continue
                if sec in present or value != points[sec]:
                    raise ValueError(f"Conflicting stored {measurement} at {sec}")
                present.add(sec)
        return present

    def write(self, site, kind, points, pending):
        measurement, field = target(kind)
        prefix = f"{measurement},site_id={site},source=tesla {field}="
        for i in range(0, len(pending), BATCH):
            lines = (f"{prefix}{points[t]} {t}\n" for t in pending[i:i + BATCH])
            self.request("/write", {"precision": "s"}, "".join(lines).encode())


def sync(client, site, data, write):
    # Check every field before writing either one. Reruns skip matches.
    pending = {}
    for kind, points in data.items():
        present = client.existing(site, kind, points)
        pending[kind] = sorted(points.keys() - present)
        print(f"{kind}: {len(present)} match, {len(pending[kind])} missing", flush=True)
    for kind, missing in pending.items():
        if not missing:
            continue
        if not write:
            raise RuntimeError("Verification failed, some readings are missing")
        client.write(site, kind, data[kind], missing)
        if len(client.existing(site, kind, data[kind])) != len(data[kind]):
            raise RuntimeError(f"Incomplete write for {kind}. Check retention before retrying.")
        print(f"{kind}: wrote and verified {len(missing)} points", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path, nargs="?", default=Path.home() / "Tesla Solar History")
    parser.add_argument("--url", default=os.getenv("INFLUX_URL", "http://127.0.0.1:8086"))
    parser.add_argument("--database", default=os.getenv("INFLUX_DATABASE", "solar"))
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--write", action="store_true", help="Insert missing points and verify")
    modes.add_argument("--verify", action="store_true", help="Compare with InfluxDB without writing")
    args = parser.parse_args()
    site, data = load_archive(args.archive)
    for kind, points in data.items():
        bounds = [datetime.fromtimestamp(t, timezone.utc).isoformat() for t in (min(points), max(points))]
        print(f"{target(kind)[0]}.{target(kind)[1]}: {len(points)} points, {bounds[0]} to {bounds[1]}")
    print(f"Daily totals sum to {math.fsum(data['energy'].values()):.3f} kWh")
    if args.write or args.verify:
        sync(Influx(args.url, args.database), site, data, args.write)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, KeyError, RuntimeError, URLError) as exc:
        sys.exit(f"Stopped: {exc}")
