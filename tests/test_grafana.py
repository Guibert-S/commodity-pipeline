"""
Lesson 15 - tests of the Grafana dashboards ("dashboards as code").

A dashboard is code: it can break when a table or a column is renamed. These tests
check every dashboard JSON file, and in the CI they RUN every PostgreSQL query of
the dashboards against the test warehouse, so a schema change that would break a
panel makes the CI red before it reaches Grafana.
"""

import json
import os
import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1] / "grafana"
DASHBOARDS = sorted((ROOT / "dashboards").glob("*.json"))
DATASOURCES_FILE = ROOT / "provisioning" / "datasources" / "datasources.yml"
PROVISIONED_UIDS = {ds["uid"] for ds in yaml.safe_load(DATASOURCES_FILE.read_text())["datasources"]}


def postgres_queries():
    for path in DASHBOARDS:
        for panel in json.loads(path.read_text())["panels"]:
            for target in panel["targets"]:
                if target["datasource"]["uid"] == "warehouse":
                    yield pytest.param(target["rawSql"], id=f"{path.stem}: {panel['title']}")


@pytest.mark.parametrize("path", DASHBOARDS, ids=lambda p: p.stem)
def test_dashboard_is_consistent(path):
    dashboard = json.loads(path.read_text())
    panels = dashboard["panels"]

    assert dashboard["uid"] and dashboard["title"]
    assert len({p["id"] for p in panels}) == len(panels), "panel ids must be unique"
    for p in panels:
        assert p["gridPos"]["x"] + p["gridPos"]["w"] <= 24, f"{p['title']} is wider than the 24-column grid"
        for t in p["targets"]:
            assert t["datasource"]["uid"] in PROVISIONED_UIDS, f"{p['title']} uses an unknown data source"
            assert t["rawSql"].strip(), f"{p['title']} has an empty query"


DSN = os.environ.get("TEST_WAREHOUSE_DSN")


@pytest.mark.skipif(not DSN, reason="needs a test PostgreSQL (TEST_WAREHOUSE_DSN)")
@pytest.mark.parametrize("sql", postgres_queries())
def test_postgres_panel_query_runs(sql):
    import psycopg

    # Replace the Grafana variables and macros by what Grafana would send
    sql = sql.replace("$ticker", "CL=F")
    sql = re.sub(r"\$__timeFilter\((\w+)\)", r"\1 BETWEEN '2000-01-01' AND '2100-01-01'", sql)
    with psycopg.connect(DSN) as conn:
        conn.execute(sql).fetchall()


# ----------------------------------------------------------------- lesson 16: alert rules
RULES_FILE = ROOT / "provisioning" / "alerting" / "rules.yml"
RULES = [r for g in yaml.safe_load(RULES_FILE.read_text())["groups"] for r in g["rules"]]


@pytest.mark.parametrize("rule", RULES, ids=lambda r: r["uid"])
def test_alert_rule_is_consistent(rule):
    ref_ids = {d["refId"] for d in rule["data"]}
    assert rule["condition"] in ref_ids
    assert rule["data"][0]["datasourceUid"] in PROVISIONED_UIDS
    assert "$" not in rule["annotations"]["summary"], "a $ would be replaced by an environment variable"


@pytest.mark.skipif(not DSN, reason="needs a test PostgreSQL (TEST_WAREHOUSE_DSN)")
@pytest.mark.parametrize(
    "rule", [r for r in RULES if r["data"][0]["datasourceUid"] == "warehouse"], ids=lambda r: r["uid"]
)
def test_alert_rule_query_runs(rule):
    import psycopg

    with psycopg.connect(DSN) as conn:
        assert conn.execute(rule["data"][0]["model"]["rawSql"]).fetchone()[0] >= 0
