#!/usr/bin/env python3
"""
The health of every publishing workflow, for catalog.geomermaids.com/status.

`build` reads, for each workflow that publishes to parquetry (dataset-*.yml
and nightly.yml):
  - its last runs, from the GitHub API;
  - when its files were last checked and last changed (_files/<name>.json);
  - the layers that failed in its last run, with how many runs in a row each
    has failed (_status/<name>.json, written by the ArcGIS builder);
and writes status.json. The page reads it from the bucket when it opens, so it
is never older than the last run of this script.

`alerts` keeps one GitHub issue per workflow that failed 3 runs in a row,
labelled catalog-health: opened when the streak reaches 3, its body rewritten
on each pass (an edit notifies nobody), closed on the next green run.

Usage:
  python3 scripts/status.py build --out status.json
  python3 scripts/status.py upload status.json [--remote parquetry:parquetry] [--dry-run]
  python3 scripts/status.py alerts status.json [--dry-run]

GITHUB_TOKEN is used when set (the workflow sets it); without it the API's
anonymous limit (60 requests an hour) is enough for one build.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
WORKFLOWS = REPO / ".github" / "workflows"
PUBLIC = "https://parquetry.geomermaids.com"
GITHUB_REPO = os.environ.get("GITHUB_REPOSITORY", "gsueur/osm-geoparquet")
API = "https://api.github.com"
KEY = "status/status.json"
RUNS = 10
ALERT_STREAK = 3
LABEL = "catalog-health"


# ------------------------------------------------------------------ reading

def get(url: str, *, token: bool = False, data: dict | None = None, method: str | None = None):
    headers = {"User-Agent": "catalog-status", "Accept": "application/json"}
    if token and (t := os.environ.get("GITHUB_TOKEN")):
        headers["Authorization"] = f"Bearer {t}"
    body = None
    if data is not None:
        body = json.dumps(data).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.load(r)


def get_or(url: str, default):
    """A published JSON file, or the default when it is not there (yet)."""
    try:
        return get(f"{url}?t={int(dt.datetime.now().timestamp())}")
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError):
        return default


def cadence_days(text: str) -> float | None:
    """How often the workflow runs on its own, from its cron lines: the
    shortest interval. None when it only runs on demand."""
    out = []
    for m in re.finditer(r'cron:\s*"([^"]+)"', text):
        _, hour, dom, _, dow = m[1].split()
        if dom != "*":
            out.append(30.0)
        elif dow != "*":
            days = sum(int(b) - int(a) + 1 if "-" in part else 1
                       for part in dow.split(",") for a, _, b in [part.partition("-")])
            out.append(7 / days)
        else:
            out.append(1 / len(hour.split(",")) if hour != "*" else 1 / 24)
    return min(out) if out else None


def cron_field(text: str, lo: int, hi: int) -> set[int]:
    out = set()
    for part in text.split(","):
        rng, _, step = part.partition("/")
        a, b = (lo, hi) if rng == "*" else (int(rng.partition("-")[0]), int(rng.partition("-")[2] or rng))
        out.update(range(a, b + 1, int(step or 1)))
    return out


def next_run(crons: list[str], now: dt.datetime) -> str | None:
    """The next scheduled start, in UTC, over all the workflow's cron lines.
    None when it only runs on demand."""
    best = None
    for expr in crons:
        mi, ho, dom, mon, dow = expr.split()
        mins, hours = sorted(cron_field(mi, 0, 59)), sorted(cron_field(ho, 0, 23))
        doms, mons = cron_field(dom, 1, 31), cron_field(mon, 1, 12)
        dows = {d % 7 for d in cron_field(dow, 0, 7)}
        for i in range(400):
            d = (now + dt.timedelta(days=i)).date()
            on_dom, on_dow = d.day in doms, (d.weekday() + 1) % 7 in dows
            # cron: when both day fields are restricted, either one matches
            ok = (on_dom or on_dow) if dom != "*" and dow != "*" else (on_dom and on_dow)
            if d.month not in mons or not ok:
                continue
            t = next((dt.datetime(d.year, d.month, d.day, h, m, tzinfo=dt.timezone.utc)
                      for h in hours for m in mins
                      if dt.datetime(d.year, d.month, d.day, h, m, tzinfo=dt.timezone.utc) > now), None)
            if t:
                best = min(best, t) if best else t
                break
    return best.isoformat().replace("+00:00", "Z") if best else None


def workflows() -> list[dict]:
    """Every workflow that publishes, with its bucket prefix and the name of
    its _files/ stamp, read from the workflow file."""
    out = []
    for f in sorted(WORKFLOWS.glob("*.yml")):
        if not (f.name.startswith("dataset-") or f.name == "nightly.yml"):
            continue
        text = f.read_text()
        name = re.search(r"^name:\s*(.+)$", text, re.M)[1].strip()
        prefixes = sorted(set(re.findall(r"parquetry:parquetry/([a-z0-9-]+)", text)))
        stamp = re.search(r"_files/([a-z0-9-]+)\.json", text)
        out.append({"workflow": f.name, "name": name, "prefix": prefixes[0] if prefixes else None,
                    "stamp": stamp[1] if stamp else None, "cadence_days": cadence_days(text),
                    "crons": re.findall(r'cron:\s*"([^"]+)"', text)})
    return out


def runs(workflow: str) -> list[dict]:
    doc = get(f"{API}/repos/{GITHUB_REPO}/actions/workflows/{workflow}/runs"
              f"?per_page={RUNS}&exclude_pull_requests=true", token=True)
    return [{"id": r["id"], "url": r["html_url"], "event": r["event"], "status": r["status"],
             "conclusion": r["conclusion"], "started": r["run_started_at"] or r["created_at"],
             "updated": r["updated_at"]}
            for r in doc["workflow_runs"]]


def parse(ts: str | None) -> dt.datetime | None:
    return dt.datetime.fromisoformat(ts.replace("Z", "+00:00")) if ts else None


def health(w: dict, now: dt.datetime) -> str:
    """ok, failing, stale or running, from the last finished run and the date
    of the last green one."""
    done = [r for r in w["runs"] if r["status"] == "completed" and r["conclusion"] not in ("cancelled", "skipped")]
    if done and done[0]["conclusion"] != "success":
        return "failing"
    last_ok = parse(w["last_success"])
    if w["cadence_days"] and (last_ok is None or now - last_ok > dt.timedelta(days=2 * w["cadence_days"] + 1)):
        return "stale"
    if w["runs"] and w["runs"][0]["status"] != "completed":
        return "running"
    return "ok" if done else "unknown"


def entry(w: dict, cats: dict[str, dict], now: dt.datetime) -> dict:
    w = dict(w)
    cat = cats.get(w["prefix"], {})
    w["title"] = cat.get("title")
    w["runs"] = runs(w["workflow"])
    done = [r for r in w["runs"] if r["status"] == "completed" and r["conclusion"] not in ("cancelled", "skipped")]
    w["streak"] = next((i for i, r in enumerate(done) if r["conclusion"] == "success"), len(done))
    w["last_success"] = next((r["updated"] for r in done if r["conclusion"] == "success"), None)
    stamp = get_or(f"{PUBLIC}/{w['prefix']}/_files/{w['stamp']}.json", {}) if w["stamp"] else {}
    # Without a stamp, the catalog's own date (shared by the workflows that
    # publish to one prefix, such as census/).
    w["checked"], w["updated"] = stamp.get("checked"), stamp.get("updated") or cat.get("updated")
    w["files"] = len(stamp.get("files", {})) or None
    w["next_run"] = next_run(w.pop("crons"), now)
    layers = get_or(f"{PUBLIC}/{w['prefix']}/_status/{w['stamp']}.json", {}) if w["stamp"] else {}
    w["failed_layers"] = layers.get("layers", {})
    w["failed_layers_run"] = layers.get("run")
    # Gone upstream (404, no such layer) and failing for 3 runs: its row in
    # the layers CSV and these files are to remove, by hand (R2 deletes are
    # confirmed, never automatic).
    w["retire"] = {k: [f"{w['prefix']}/{v['theme']}/{k}.{ext}" for ext in ("parquet", "pmtiles", "png")]
                   + [f"{w['prefix']}/catalog/{v['theme']}/{k}/"]
                   for k, v in w["failed_layers"].items() if v.get("gone") and v.get("quarantined")
                   and v.get("theme")}
    w["health"] = health(w, now)
    return w


def build(out: Path) -> None:
    now = dt.datetime.now(dt.timezone.utc)
    ws = workflows()
    prefixes = sorted({w["prefix"] for w in ws if w["prefix"]})
    with ThreadPoolExecutor(8) as pool:
        cats = dict(zip(prefixes, pool.map(lambda p: get_or(f"{PUBLIC}/{p}/catalog/catalog.json", {}), prefixes)))
        entries = list(pool.map(lambda w: entry(w, cats, now), ws))
    counts: dict[str, int] = {}
    for e in entries:
        counts[e["health"]] = counts.get(e["health"], 0) + 1
    counts["quarantined_layers"] = sum(v.get("quarantined", False) for e in entries
                                       for v in e["failed_layers"].values())
    counts["to_retire"] = sum(len(e["retire"]) for e in entries)
    doc = {"generated": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "repo": f"https://github.com/{GITHUB_REPO}",
           "counts": counts, "workflows": entries}
    out.write_text(json.dumps(doc, indent=1) + "\n")
    print(f"{len(entries)} workflows: " + ", ".join(f"{v} {k}" for k, v in sorted(counts.items())))
    for e in entries:
        if e["health"] != "ok" or e["failed_layers"]:
            print(f"  {e['health']:8} {e['name']}: streak {e['streak']}, {len(e['failed_layers'])} failed layers"
                  + (f", to retire: {', '.join(e['retire'])}" if e["retire"] else ""))


def upload(path: Path, remote: str, *, dry_run: bool) -> None:
    cmd = ["rclone", "copyto", "--ignore-times", "--header-upload", "Cache-Control: public, max-age=60",
           "--header-upload", "Content-Type: application/json", str(path), f"{remote}/{KEY}"]
    print(f"  $ {' '.join(cmd)}")
    if not dry_run:
        subprocess.run(cmd, check=True)


# ------------------------------------------------------------------- alerts

def issue_body(w: dict) -> str:
    lines = [f"`{w['workflow']}` has failed {w['streak']} runs in a row.", "",
             "Recent runs:", ""]
    lines += [f"- {r['started'][:16].replace('T', ' ')} {r['event']}: "
              f"{r['conclusion'] or r['status']} ({r['url']})" for r in w["runs"][:5]]
    if w["failed_layers"]:
        lines += ["", "Layers that failed in its last run:", ""]
        lines += [f"- `{k}` ({v['streak']} runs, since {v['since'][:10]}"
                  f"{', quarantine' if v.get('quarantined') else ''}"
                  f"{', gone upstream: to retire' if k in w.get('retire', {}) else ''}): {v['error'][:200]}"
                  for k, v in sorted(w["failed_layers"].items())]
    lines += ["", "Status page: https://catalog.geomermaids.com/status/", "",
              "This issue is kept by `status.yml`: its body is rewritten on each pass, "
              "and it is closed on the next green run."]
    return "\n".join(lines)


def alerts(path: Path, *, dry_run: bool) -> None:
    doc = json.loads(path.read_text())
    base = f"{API}/repos/{GITHUB_REPO}"
    open_issues = get(f"{base}/issues?labels={LABEL}&state=open&per_page=100", token=True)
    by_title = {i["title"]: i for i in open_issues}
    if not dry_run:
        try:
            get(f"{base}/labels/{LABEL}", token=True)
        except urllib.error.HTTPError as e:
            if e.code != 404:
                raise
            get(f"{base}/labels", token=True, method="POST",
                data={"name": LABEL, "color": "d2553a", "description": "Opened and closed by status.yml"})
    for w in doc["workflows"]:
        title = f"{w['name']} has failed {ALERT_STREAK}+ runs in a row"
        issue = by_title.get(title)
        if w["streak"] >= ALERT_STREAK:
            body = issue_body(w)
            if issue is None:
                print(f"  open: {title}")
                if not dry_run:
                    get(f"{base}/issues", token=True, method="POST",
                        data={"title": title, "body": body, "labels": [LABEL]})
            elif issue["body"] != body:
                print(f"  update: {title}")
                if not dry_run:
                    get(f"{base}/issues/{issue['number']}", token=True, method="PATCH", data={"body": body})
        elif issue is not None and w["streak"] == 0:
            ok = next(r for r in w["runs"] if r["conclusion"] == "success")
            print(f"  close: {title}")
            if not dry_run:
                get(f"{base}/issues/{issue['number']}/comments", token=True, method="POST",
                    data={"body": f"Green again: {ok['url']}"})
                get(f"{base}/issues/{issue['number']}", token=True, method="PATCH",
                    data={"state": "closed", "state_reason": "completed"})


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("--out", type=Path, required=True)
    u = sub.add_parser("upload")
    u.add_argument("path", type=Path)
    u.add_argument("--remote", default="parquetry:parquetry")
    u.add_argument("--dry-run", action="store_true")
    a = sub.add_parser("alerts")
    a.add_argument("path", type=Path)
    a.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    if args.cmd == "build":
        build(args.out)
    elif args.cmd == "upload":
        upload(args.path, args.remote, dry_run=args.dry_run)
    else:
        alerts(args.path, dry_run=args.dry_run)


if __name__ == "__main__":
    sys.exit(main())
