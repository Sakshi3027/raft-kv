"""writes dashboards/raft-kv.json. edit this, not the json.

    python3 deploy/grafana/gen.py
"""
import json, os

DS = {"type": "prometheus", "uid": "prom"}
panels, y = [], 0


def panel(title, kind, targets, w=12, h=8, unit=None, desc="", **extra):
    global y
    x = sum(p["gridPos"]["w"] for p in panels if p["gridPos"]["y"] == y) % 24
    if x + w > 24:
        x = 0
    p = {
        "id": len(panels) + 1, "title": title, "type": kind, "datasource": DS, "description": desc,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [{"datasource": DS, "refId": chr(65 + i), "expr": e, "legendFormat": l} for i, (e, l) in enumerate(targets)],
        "fieldConfig": {"defaults": {"unit": unit or "short"}, "overrides": []},
        "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
    }
    p.update(extra)
    panels.append(p)
    if x + w >= 24:
        y += h


def row_end(h):
    global y
    y += h


# top: the things you look at first during an incident
panel("Groups without a leader", "stat", [("count(sum by (group) (raft_is_leader) == 0) or vector(0)", "")], w=6, h=4,
      desc="Should be 0. Anything else means a raft group can't serve reads or writes.",
      fieldConfig={"defaults": {"unit": "short", "thresholds": {"mode": "absolute", "steps": [
          {"color": "green", "value": None}, {"color": "red", "value": 1}]}}, "overrides": []},
      options={"colorMode": "background", "reduceOptions": {"calcs": ["lastNotNull"]}})
panel("Nodes up", "stat", [('sum(up{job="raft-kv"})', "")], w=6, h=4,
      options={"colorMode": "value", "reduceOptions": {"calcs": ["lastNotNull"]}})
panel("Requests / s", "stat", [("sum(rate(kv_requests_total[30s]))", "")], w=6, h=4, unit="reqps",
      fieldConfig={"defaults": {"unit": "reqps", "color": {"mode": "fixed", "fixedColor": "blue"}}, "overrides": []},
      options={"colorMode": "value", "graphMode": "area", "reduceOptions": {"calcs": ["lastNotNull"]}})
panel("Failing requests", "stat", [('sum(rate(kv_requests_total{status=~"timeout|error"}[30s])) / sum(rate(kv_requests_total[30s])) or vector(0)', "")],
      w=6, h=4, unit="percentunit",
      fieldConfig={"defaults": {"unit": "percentunit", "thresholds": {"mode": "absolute", "steps": [
          {"color": "green", "value": None}, {"color": "orange", "value": 0.01}, {"color": "red", "value": 0.05}]}}, "overrides": []},
      options={"colorMode": "background", "reduceOptions": {"calcs": ["lastNotNull"]}})

panel("Who leads each group", "state-timeline", [("raft_is_leader == 1", "group {{group}}: {{node}}")], w=24, h=7,
      desc="One bar per group, colored by the node leading it. A gap is a group without a leader.",
      options={"showValue": "never", "mergeValues": True, "rowHeight": 0.8, "legend": {"showLegend": False}})
panel("Term", "timeseries", [("max by (group) (raft_term)", "group {{group}}")], w=12, h=7,
      desc="Goes up by one per election. A staircase means leadership keeps changing.")
panel("Elections / min", "timeseries", [("max by (group) (increase(raft_term_changes_total[1m]))", "group {{group}}")], w=12, h=7)

panel("Requests / s by op and status", "timeseries", [("sum by (op, status) (rate(kv_requests_total[30s]))", "{{op}} {{status}}")],
      w=12, h=8, unit="reqps")
panel("Latency p50 / p99", "timeseries", [
    ("histogram_quantile(0.5, sum by (le, op) (rate(kv_request_duration_seconds_bucket[30s])))", "p50 {{op}}"),
    ("histogram_quantile(0.99, sum by (le, op) (rate(kv_request_duration_seconds_bucket[30s])))", "p99 {{op}}"),
], w=12, h=8, unit="s")

panel("Commits / s per node", "timeseries", [("sum by (node) (rate(raft_commit_index[30s]))", "{{node}}")], w=12, h=8,
      desc="Log entries committed per second, as each node sees it. Every node in a group should track the others.")
panel("Follower lag (entries behind the furthest node)", "timeseries", [
    ("max by (group) (raft_commit_index) - on (group) group_right min by (group, node) (raft_commit_index)", "{{node}} group {{group}}")],
    w=12, h=8, desc="Should hover near 0. A line that keeps climbing is a node that stopped keeping up.")

dash = {
    "uid": "raft-kv", "title": "raft-kv", "tags": ["raft"], "timezone": "browser", "schemaVersion": 39,
    "refresh": "5s", "time": {"from": "now-10m", "to": "now"}, "panels": panels,
}
out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dashboards", "raft-kv.json")
json.dump(dash, open(out, "w"), indent=2)
print("wrote", out)
