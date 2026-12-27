"""Local checks for the archive importer and history dashboard."""
import hashlib
import json
import tempfile
import unittest
from datetime import datetime
from io import BytesIO
from pathlib import Path
from unittest.mock import Mock
from urllib.error import HTTPError

import import_tesla as solar


def second(iso):
    return int(datetime.fromisoformat(iso).timestamp())


class ArchiveTest(unittest.TestCase):
    def test_interval_alignment(self):
        for day, minutes in (("2026-10-31", 75), ("2026-11-01", 75), ("2026-11-02", 15)):
            with self.subTest(day=day):
                reported = second(day + "T12:00:00-08:00")
                self.assertEqual(solar.interval_starts({reported: 1.25}),
                                 {reported - minutes * 60: 1.25})

    def test_spring_overlap(self):
        before = second("2026-03-08T23:00:00-08:00")
        after = before + 3600
        self.assertEqual(solar.interval_starts({before: 0, after: 0}), {before - 900: 0})
        with self.assertRaisesRegex(ValueError, "Conflicting aligned"):
            solar.interval_starts({before: 0, after: 1})

    def test_completed_days_only_and_checksum(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            report = dict(site_id="42", through="2026-12-02", missing_files=[],
                          counts=dict(energy_files=1, power_files=1))
            (root / "coverage.json").write_text(json.dumps(report))
            manifest = []
            for kind, field in (("power", "solar_power"), ("energy", "solar_energy_exported")):
                path = root / kind / "2026" / "sample.json"
                path.parent.mkdir(parents=True)
                rows = [{"timestamp": f"2026-12-0{i}T12:00:00-08:00", field: value}
                        for i, value in ((1, 1234), (2, 0))]
                raw = json.dumps({"response": {"time_series": rows}}).encode()
                path.write_bytes(raw)
                manifest.append(f"{hashlib.sha256(raw).hexdigest()}  {path.relative_to(root)}")
            (root / "SHA256SUMS").write_text("\n".join(manifest))
            t = second(rows[0]["timestamp"])
            self.assertEqual(solar.load_archive(root), ("42", {
                "power": {t: 1.234}, "aligned": {t - 900: 1.234}, "energy": {t: 1.234},
            }))
            path.write_bytes(b"{}")
            with self.assertRaisesRegex(ValueError, "Invalid or repeated"):
                solar.load_archive(root)

    def test_import_is_scoped_and_idempotent(self):
        db = solar.Influx("http://localhost", "solar")
        db.request = Mock(return_value=b'{"results":[{"series":[{"values":[[900000000000,1.5]]}]}]}')
        for kind, (measurement, field) in {
            "power": ("site_power", "Power"),
            "aligned": ("site_power", "IntervalPower"),
            "energy": ("site_energy", "DailyEnergy"),
        }.items():
            with self.subTest(kind=kind):
                db.request.reset_mock()
                solar.sync(db, "42", {kind: {900: 1.5}}, write=True)
                db.request.assert_called_once()
                path, params = db.request.call_args.args
                self.assertEqual(path, "/query")
                self.assertIn(f'SELECT "{field}" FROM "{measurement}"', params["q"])
                self.assertIn('''"source" = 'tesla' AND "site_id" = '42' ''', params["q"])
                db.write("42", kind, {900: 1.5}, [900])
                self.assertEqual(db.request.call_args.args[2],
                                 f"{measurement},site_id=42,source=tesla {field}=1.5 900\n".encode())

    def test_database_errors_do_not_echo_site_data(self):
        db = solar.Influx("http://localhost", "solar")
        db.opener = Mock()
        payload = b'{"error":"bad line with site_id=42"}'
        db.opener.open.side_effect = HTTPError(db.url, 400, "Bad request", {}, BytesIO(payload))
        with self.assertRaisesRegex(RuntimeError, "^InfluxDB HTTP 400 on /write$"):
            db.write("42", "energy", {900: 1}, [900])
        db.request = Mock(return_value=b'{"results":[' + payload + b']}')
        with self.assertRaisesRegex(RuntimeError, "^InfluxDB query failed for site_energy[.]DailyEnergy$"):
            db.existing("42", "energy", {900: 1})

    def test_conflict_stops_before_any_write(self):
        db = solar.Influx("http://localhost", "solar")
        db.request = Mock(side_effect=[b'{"results":[{}]}',
                                       b'{"results":[{"series":[{"values":[[900000000000,2]]}]}]}'])
        with self.assertRaisesRegex(ValueError, "Conflicting stored"):
            solar.sync(db, "42", {"power": {900: 1}, "energy": {900: 1}}, write=True)
        self.assertTrue(all(c.args[0] == "/query" for c in db.request.call_args_list))


class HistoryTest(unittest.TestCase):
    def test_dashboard_templates_are_portable(self):
        root = Path(__file__).resolve().parents[1] / "grafana"
        dashboards = {role: json.loads((root / filename).read_text()) for role, filename in (
            ("Inverters", "solar-dashboard.json"), ("History", "history-dashboard.json"),
        )}
        for role, dashboard in dashboards.items():
            title = "Delta Solar " + role
            self.assertEqual(dashboard["spec"]["title"], title)
            self.assertEqual(dashboard["metadata"]["name"], title.lower().replace(" ", "-"))
        spec = dashboards["History"]["spec"]
        variables = {v["spec"]["name"]: v["spec"] for v in spec["variables"]}
        for name in ("site", "inverterA", "inverterB"):
            var = variables[name]
            self.assertTrue(var["skipUrlSync"])
            self.assertEqual(var["current"], {"text": "", "value": ""})
            self.assertEqual(var["options"], [])
            self.assertEqual(var["query"]["datasource"]["name"], "solar-influxdb")
        self.assertIn(""" "serial" != '$inverterA'""", variables["inverterB"]["definition"])
        for link in spec["links"]:
            self.assertRegex(link["url"], r"^/d/delta-solar-(history|inverters)(?:[?]|$)")
            self.assertNotRegex(link["url"], r"from=\d+")

    def test_panel_sources_and_pairing(self):
        path = Path(__file__).resolve().parents[1] / "grafana" / "history-dashboard.json"
        spec = json.loads(path.read_text())["spec"]
        panels = [v["spec"] for v in spec["elements"].values()]
        self.assertEqual(len(panels), len(spec["layout"]["spec"]["items"]))
        for panel in panels:
            with self.subTest(title=panel["title"]):
                data = panel["data"]["spec"]
                sql = [q["spec"]["query"]["spec"]["query"] for q in data["queries"]]
                for q in sql:
                    self.assertIn("$timeFilter", q)
                    self.assertNotRegex(q, "solar_comparison|tesla_power|tesla_energy")
                    if 'FROM "inverter_data"' in q:
                        self.assertIn('"serial" = \'$inverter', q)
                        self.assertNotIn('"serial" =~', q)
                        if '"devices" = 2' in q:
                            self.assertIn("$inverterA", q)
                            self.assertIn("$inverterB", q)
                    if '"site_' in q:
                        self.assertIn('''"source" = 'tesla' ''', q)
                        self.assertIn('''"site_id" = '$site' ''', q + " ")
                if panel["vizConfig"]["group"] == "stat":
                    self.assertIn('FROM "site_energy"', sql[0])
                    self.assertIn('"devices" = 2', sql[1])
                    self.assertIn('"reset_drop" > 0', sql[1])
                    self.assertIn('"segments" = 3', sql[1])
                    self.assertNotIn("${samples}", sql[1])
                    first = data["transformations"][0]
                    self.assertEqual(first["group"], "joinByField")
                    self.assertEqual(first["spec"]["options"]["mode"], "inner")


if __name__ == "__main__":
    unittest.main()
