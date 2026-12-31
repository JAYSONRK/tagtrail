"""The provisioned Grafana files: they must fit together and stay generic.

Whether the queries give the right picture was checked by hand against a real Grafana.
"""

import json
import re
from pathlib import Path

import yaml

from tagtrail.collector.logic import Quality

PROVISIONING = Path(__file__).parent.parent / "grafana" / "provisioning"
DASHBOARDS = sorted((PROVISIONING / "dashboards").glob("*.json"))


def load(path):
    dashboard = json.loads(path.read_text(encoding="utf-8"))
    queries = [t["query"] for p in dashboard["panels"] for t in p.get("targets", [])]
    queries += [
        v["query"]["query"] for v in dashboard["templating"]["list"] if v["type"] == "query"
    ]
    return dashboard, queries


def test_dashboards_use_the_provisioned_data_source():
    source = yaml.safe_load((PROVISIONING / "datasources" / "influxdb.yml").read_text())
    uid = source["datasources"][0]["uid"]
    assert DASHBOARDS
    for path in DASHBOARDS:
        dashboard, _ = load(path)
        parts = [p for p in dashboard["panels"] if p["type"] != "row"]
        parts += [v for v in dashboard["templating"]["list"] if v["type"] == "query"]
        assert {p["datasource"]["uid"] for p in parts} == {uid}
        ids = [p["id"] for p in dashboard["panels"]]
        assert len(ids) == len(set(ids))


def test_queries_name_only_what_is_stored_and_no_fixed_bucket():
    for path in DASHBOARDS:
        _, queries = load(path)
        for query in queries:
            assert set(re.findall(r'_measurement == "(\w+)"', query)) <= {
                "reading",
                "event",
                "buffer",
            }
            assert "v.defaultBucket" in query
            assert not re.search(r'r\.(site|device|tag) == "[^$]', query)


def test_a_missing_unit_is_never_sorted_as_an_empty_string():
    # InfluxDB's sort() then shows units next to the wrong tags (seen with a real energy meter).
    dashboard, _ = load(PROVISIONING / "dashboards" / "tagtrail-overview.json")
    queries = [t["query"] for p in dashboard["panels"] for t in p.get("targets", [])]
    shown = [q for q in queries if re.search(r'keep\(columns: \[[^]]*"unit"', q)]
    assert len(shown) == 2  # latest values, trends
    for query in shown:
        replaced = query.index('if r.unit == "" then "-"')
        assert query.index("sort(columns:") > replaced


def test_every_quality_the_collector_sends_has_its_own_colour():
    dashboard, _ = load(PROVISIONING / "dashboards" / "tagtrail-overview.json")
    table = next(p for p in dashboard["panels"] if p["title"] == "Latest values")
    properties = [q for o in table["fieldConfig"]["overrides"] for q in o["properties"]]
    (mappings,) = [q["value"] for q in properties if q["id"] == "mappings"]
    assert {q.value for q in Quality} | {"stale"} == set(mappings[0]["options"])
