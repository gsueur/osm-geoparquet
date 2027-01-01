#!/usr/bin/env python3
"""
Build the index of every dataset in the Geomermaids catalogs: one row per
dataset, so that finding one is a query and not a walk of 3,000 STAC pages.

Everything in it is read from the published catalogs (scripts/catalog_root.py
names them): nothing is written by hand except COVERS, the place each catalog
covers. A dataset's own collection.json, README.md and AGENTS.md stay the
reference for how to read it; the index says which one to open.

  datasets.parquet  one row per dataset, for DuckDB
  parts.parquet     one row per file of the datasets split by county, state or
                    country, with the place's name
  datasets.json     both, for a program that does not read Parquet (Geobox):
                    each dataset with its parts, and its columns' names only
  README.md         the columns, and how to search

They go to <PUBLIC_BASE>/index/, not beside the root catalog: the root is a
static site deployed by hand, and the index follows every publish.

A page that cannot be read stops the build, and so does a catalog that lost
more than a few of its datasets against the published index (--allow-drop when
it is meant): an index that silently lacks a catalog is worse than one a few
hours old. States retire a layer now and then, so a small loss goes through
and is printed.

Overture Maps and NAIP are not in it: their catalogs are their publishers'.

Usage:
  python3 scripts/catalog_index.py build --dest out/index [--allow-drop]
  python3 scripts/catalog_index.py upload out/index [--remote parquetry:parquetry] [--dry-run]
  python3 scripts/catalog_index.py search out/index "flood zones los angeles"
  python3 scripts/catalog_index.py check   # offline: every catalog and every publishing workflow is known
  python3 scripts/catalog_index_test.py       # offline: the build and the search on a small catalog
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
import unicodedata
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urljoin

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))
import catalog_root  # noqa: E402
from catalog import PUBLIC_BASE, REPO, REPO_URL, now_rfc3339  # noqa: E402

PREFIX = "index"
VERSION = 1
FILES = {"datasets.parquet": "application/vnd.apache.parquet",
         "parts.parquet": "application/vnd.apache.parquet",
         "README.md": "text/markdown; charset=utf-8",
         "datasets.json": "application/json"}  # last: the file Geobox reads
READERS = 32
# A catalog that lost more of its published datasets than this stops the build.
MAX_DROP = 0.05
MAX_DROP_COUNT = 2

# The place each catalog covers, in words a search uses.
COVERS = {
    "osm": "Canada, Mexico, United States",
    "gmwid": "World",
    "gaul": "World",
    "geoboundaries": "World",
    "worldpop": "World",
    "clc": "Europe",
    "natural-earth": "World",
    "nfhl": "United States",
    "geoconnex": "United States",
    "fire": "United States",
    "nri": "United States",
    "wetlands": "United States",
    "padus": "United States",
    "schools": "United States",
    "structures": "United States",
    "addresses": "United States",
    "gazetteer": "World",
    "census": "United States",
    "massgis": "Massachusetts, United States",
    "maine": "Maine, United States",
    "nh": "New Hampshire, United States",
    "ny": "New York, United States",
    "ca": "California, United States",
    "wa": "Washington, United States",
    "or": "Oregon, United States",
    "vt": "Vermont, United States",
    "ri": "Rhode Island, United States",
    "ct": "Connecticut, United States",
    "appalachian-trail": "Appalachian Trail, Georgia to Maine, United States",
    "pacific-crest-trail": "Pacific Crest Trail, California, Oregon and Washington, United States",
    "continental-divide-trail": "Continental Divide Trail, New Mexico to Montana, United States",
    "usgs-rasters": "United States",
    "copernicus-dem": "World",
    "sentinel-2": "World",
}

# Keywords that name a format or repeat the catalog's place: no help in a search.
# Datasets that cover less than their catalog, by the start of their name.
COVERS_LESS = {"gazetteer/census-": "United States"}
# Files listed beside a dataset's parts that are not one of them: the whole
# dataset again, on H3 cells. Its guide names them.
DERIVED = {"h3"}

NOT_KEYWORDS = {"geoparquet", "pmtiles", "parquet", "cog"}
# Where a description stops saying what the data is and starts saying how the
# file was made. The state catalogs open a paragraph with the first form.
PROVENANCE = re.compile(
    r"'s layer, [\d,]+ rows?\b|\b[Cc]olumns and values unchanged\b|\bGeoParquet\b|\bPMTiles\b"
    r"|\bs3://|\brow groups?\b|\bHilbert|\bPublished twice\b|\bCredit:|\blayouts of the same\b"
    r"|^One file per |\bCloud-Optimized\b")
ABOUT_MAX = 400


def fetch(url: str, stamp: str) -> dict:
    """One JSON page, past the CDN's five-minute copy: the index is often built
    minutes after a publish."""
    for attempt in range(4):
        try:
            req = urllib.request.Request(f"{url}?t={stamp}", headers={"User-Agent": "catalog-index"})
            with urllib.request.urlopen(req, timeout=60) as r:
                return json.load(r)
        except (urllib.error.URLError, TimeoutError, ConnectionError, json.JSONDecodeError) as e:
            if isinstance(e, urllib.error.HTTPError) and e.code == 404 or attempt == 3:
                raise RuntimeError(f"{url}: {e}") from e
            time.sleep(2 ** attempt)
    raise AssertionError


def walk(prefixes: list[str], unpublished: set[str]) -> list[dict]:
    """Every collection below the catalogs, in the catalogs' order, with the
    titles of the catalogs above it."""
    stamp = str(int(time.time()))
    out, seen = [], set()
    level = [(catalog_root.child_url(p), p, []) for p in prefixes]

    def first(x: tuple) -> dict | None:
        """A dataset's catalog, None while it is registered but not yet
        published: its workflow's first run writes it. A catalog that was
        published and is gone still stops the build, in shrunk()."""
        try:
            return fetch(x[0], stamp)
        except RuntimeError as e:
            if isinstance(e.__cause__, urllib.error.HTTPError) and e.__cause__.code == 404:
                print(f"  not published yet: {x[1]}")
                unpublished.add(x[1])
                return None
            raise

    with ThreadPoolExecutor(READERS) as pool:
        top = True
        while level:
            nxt = []
            docs = pool.map(first if top else lambda x: fetch(x[0], stamp), level)
            top = False
            for (url, prefix, above), doc in zip(level, docs):
                if doc is None:
                    continue
                if doc["type"] == "Collection":
                    out.append({"url": url, "prefix": prefix, "above": above, "doc": doc})
                    continue
                here = [*above, {"url": url, "title": doc["title"], "description": doc["description"]}]
                for link in doc["links"]:
                    if link["rel"] == "child" and (child := urljoin(url, link["href"])) not in seen:
                        seen.add(child)
                        nxt.append((child, prefix, here))
            level = nxt
        # Rasters listed where they are served: one file per item.
        pages = [(c, urljoin(c["url"], link["href"])) for c in out
                 for link in c["doc"]["links"] if link["rel"] == "item"]
        for (c, url), item in zip(pages, pool.map(lambda x: fetch(x[1], stamp), pages)):
            c.setdefault("items", []).append((url, item))
    order = {p: i for i, p in enumerate(prefixes)}
    return sorted(out, key=lambda c: (order[c["prefix"]], c["url"]))


def plain(text: str) -> str:
    text = re.sub(r"\[([^\]]+)\]\([^)]*\)", r"\1", text)
    text = re.sub(r"https?://\S+", "", text)
    return re.sub(r"\s+", " ", text.replace("`", "")).strip()


def about(title: str, description: str) -> str | None:
    """What the dataset is, in the publisher's words: the sentences before the
    ones on the file. None when the description only repeats the title."""
    kept: list[str] = []
    for para in re.split(r"\n\s*\n", description):
        stop = False
        for s in re.split(r"(?<=[.!?])(?<!\b[A-Z]\.)\s+(?=[A-Z\"'(])", para):
            if PROVENANCE.search(s):
                # "The world file and one GeoParquet file per state" still says
                # what the data is when nothing did before it.
                if not kept and "'s layer," not in s:
                    kept.append(plain(re.split(PROVENANCE, s)[0]).rstrip(" :;,(") if len(
                        re.split(PROVENANCE, s)[0]) > 60 else plain(s))
                stop = True
                break
            if (t := plain(s)) and t.rstrip(".").lower() != title.rstrip(".").lower():
                kept.append(t)
        if stop:
            break
    text = " ".join(kept)
    if len(text) > ABOUT_MAX:
        text = text[:ABOUT_MAX].rsplit(" ", 1)[0].rstrip(",;:") + "..."
    return text or None


def keywords(doc: dict) -> list[str]:
    seen, out = set(), []
    for k in doc.get("keywords", []):
        low = k.strip().lower()
        if low and low not in NOT_KEYWORDS and low not in seen:
            seen.add(low)
            out.append(k.strip())
    return out


def is_parquet(a: dict) -> bool:
    return "parquet" in a.get("type", "") or a["href"].endswith(".parquet")


def row(c: dict) -> dict:
    url, doc, root = c["url"], c["doc"], c["above"][0]
    assets = {k: {**a, "href": urljoin(url, a["href"])} for k, a in doc.get("assets", {}).items()}
    main, index = assets.get("data"), assets.get("index")
    parts = [{"key": k.removeprefix("data-"), "title": a.get("title", k), "href": a["href"],
              "size": a.get("file:size")}
             for k, a in assets.items() if k.startswith("data-") and "data" in a.get("roles", [])
             and k.removeprefix("data-") not in DERIVED]
    for item_url, item in c.get("items", []):
        a = item["assets"]["data"]
        parts.append({"key": item["id"], "title": a.get("title", item["id"]),
                      "href": urljoin(item_url, a["href"]), "size": a.get("file:size")})
    columns = [{"name": x["name"], "type": x.get("type"), "description": x.get("description")}
               for x in doc.get("table:columns", [])]
    rasters = any("tiff" in a.get("type", "") for a in
                  ([main] if main else list((doc.get("item_assets") or {}).values())))
    kind = ("raster" if rasters else
            "vector" if doc.get("table:primary_geometry") or not columns else "table")
    ref = f"{c['prefix']}/{doc['id']}"
    links = {}
    for link in doc["links"]:
        links.setdefault(link["rel"], []).append(link)
    tiles = links.get("pmtiles", [])
    sized = [a for a in ([main] if main else []) + parts if a]
    bbox = doc["extent"]["spatial"]["bbox"][0]
    interval = doc["extent"]["temporal"]["interval"][0]
    crs = next((a["proj:code"] for a in ([main] if main else []) + list(assets.values())
                if a.get("proj:code")), None)
    # Rasters say it on each item; one that differs, or is silent, and it is unknown.
    if not crs and len(said := {i["properties"].get("proj:code") for _, i in c.get("items", [])}) == 1:
        crs = said.pop()
    return {
        "ref": ref,
        "title": doc["title"],
        "about": about(doc["title"], doc["description"]),
        "covers": next((v for k, v in COVERS_LESS.items() if ref.startswith(k)), COVERS[c["prefix"]]),
        "theme": c["above"][-1]["title"] if len(c["above"]) > 1 else None,
        "keywords": keywords(doc),
        "catalog": root["title"],
        "kind": kind,
        "row_count": doc.get("table:row_count"),
        "crs": crs,
        "bbox": bbox if len(bbox) == 4 else [*bbox[:2], *bbox[3:5]],
        "date_from": (interval[0] or "")[:10] or None,
        "date_to": (interval[1] or "")[:10] or None,
        "updated": doc.get("updated"),
        "checked": doc.get("checked"),
        "file": main["href"] if main else None,
        "size": main.get("file:size") if main else None,
        "n_parts": len(parts),
        "parts_glob": doc.get("partition:glob"),
        "index_file": index["href"] if index and is_parquet(index) else None,
        "index_about": index.get("description") if index and is_parquet(index) else None,
        "tiles": tiles[0]["href"] and urljoin(url, tiles[0]["href"]) if len(tiles) == 1 else None,
        "tiles_layers": tiles[0].get("pmtiles:layers", []) if len(tiles) == 1 else [],
        "license": doc.get("license"),
        "attribution": doc.get("attribution"),
        "columns": columns,
        "guide": next((urljoin(url, x["href"]) for x in links.get("agents", [])), None),
        "url": url,
        "catalog_url": root["url"],
        "parts": parts,
        "total_size": sum(a.get("file:size") or a.get("size") or 0 for a in sized) or None,
        "_expected": doc.get("partition:file_count"),
        "_section": Path(url).parent.parent.name,
    }


def unique_refs(rows: list[dict]) -> None:
    """Two catalogs under one prefix (layers and rasters) can hold the same id:
    the later one takes its section's name too."""
    seen: set[str] = set()
    for r in rows:
        section = r.pop("_section")
        if r["ref"] in seen:
            prefix, _, name = r["ref"].partition("/")
            r["ref"] = f"{prefix}/{section}/{name}"
        if r["ref"] in seen:
            sys.exit(f"two datasets named {r['ref']}: {r['url']}")
        seen.add(r["ref"])


DATASETS_SQL = """
CREATE TABLE d AS SELECT * EXCLUDE (parts) FROM read_json(?, format='array', maximum_object_size=200000000,
  columns={ref:'VARCHAR', title:'VARCHAR', about:'VARCHAR', covers:'VARCHAR', theme:'VARCHAR',
    keywords:'VARCHAR[]', catalog:'VARCHAR', kind:'VARCHAR', row_count:'BIGINT', crs:'VARCHAR',
    bbox:'DOUBLE[]', date_from:'DATE', date_to:'DATE', updated:'TIMESTAMPTZ', checked:'TIMESTAMPTZ',
    file:'VARCHAR', size:'BIGINT', total_size:'BIGINT', n_parts:'INTEGER', parts_glob:'VARCHAR',
    index_file:'VARCHAR', index_about:'VARCHAR', tiles:'VARCHAR', tiles_layers:'VARCHAR[]',
    license:'VARCHAR', attribution:'VARCHAR',
    columns:'STRUCT(name VARCHAR, type VARCHAR, description VARCHAR)[]',
    guide:'VARCHAR', url:'VARCHAR', catalog_url:'VARCHAR',
    parts:'STRUCT(key VARCHAR, title VARCHAR, href VARCHAR, size BIGINT)[]'})
"""


def write(rows: list[dict], dest: Path) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    raw = dest / "_rows.json"
    raw.write_text(json.dumps(rows))
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    con.execute(DATASETS_SQL, [str(raw)])
    con.execute("""CREATE TABLE p AS SELECT r.ref, r.title AS dataset, u.key, u.title AS place, u.href AS file, u.size
        FROM (SELECT ref, title, unnest(parts) AS u FROM read_json(?, format='array', maximum_object_size=200000000,
          columns={ref:'VARCHAR', title:'VARCHAR',
                   parts:'STRUCT(key VARCHAR, title VARCHAR, href VARCHAR, size BIGINT)[]'})) r""", [str(raw)])
    for table, name in (("d", "datasets"), ("p", "parts")):
        con.execute(f"COPY {table} TO '{dest / name}.parquet' (FORMAT parquet, COMPRESSION zstd)")
    raw.unlink()
    slim = [{k: v for k, v in {**r, "columns": [x["name"] for x in r["columns"]]}.items()
             if v not in (None, [])} for r in rows]
    cats = {}
    for r in rows:
        cats.setdefault(r["catalog_url"], {"url": r["catalog_url"], "title": r["catalog"],
                                           "covers": COVERS[r["ref"].split("/")[0]], "datasets": 0})["datasets"] += 1
    summaries = {catalog_root.child_url(p): s for p, s, _ in catalog_root.DATASETS}
    for u, cat in cats.items():
        cat["summary"] = summaries[u]
    (dest / "datasets.json").write_text(json.dumps(
        {"version": VERSION, "built": now_rfc3339(), "catalogs": list(cats.values()), "datasets": slim},
        ensure_ascii=False, separators=(",", ":")))
    (dest / "README.md").write_text(readme(rows))


def readme(rows: list[dict]) -> str:
    base = f"{PUBLIC_BASE}/{PREFIX}"
    return f"""\
# Index of the Geomermaids catalogs

One row per dataset of [catalog.geomermaids.com]({catalog_root.ROOT_URL}/catalog.json),
built from the published catalogs after each of their updates. Search it to
find a dataset, then open its `guide` (how to read it: keys, codes, pitfalls)
and query its `file`.

| File | Holds |
|---|---|
| [datasets.parquet]({base}/datasets.parquet) | one row per dataset |
| [parts.parquet]({base}/parts.parquet) | one row per file of a dataset split by county, state, country, year or tile, with its name (`place`) |
| [datasets.json]({base}/datasets.json) | both in one document, columns by name only |

```sql
-- which datasets are about zoning in Vermont?
SELECT ref, title, about, file, guide
FROM '{base}/datasets.parquet'
WHERE covers ILIKE '%vermont%' AND concat_ws(' ', title, about) ILIKE '%zoning%';

-- the file that holds one county's flood zones
SELECT place, file FROM '{base}/parts.parquet'
WHERE ref = 'nfhl/flood-hazard-areas' AND place ILIKE 'los angeles%';

-- which datasets have this column?
SELECT ref, title, c.type, c.description
FROM (SELECT ref, title, unnest(columns) AS c FROM '{base}/datasets.parquet') WHERE c.name = 'GEOID';
```

## Columns of datasets.parquet

| Column | Meaning |
|---|---|
| ref | the dataset's name: catalog, then dataset |
| title, about | what it is, in its publisher's words |
| covers, bbox | the place, in words and as west, south, east, north (west greater than east crosses the 180th meridian) |
| theme, keywords | its section in its catalog, and its subjects |
| kind | `vector`, `table` (no geometry) or `raster` |
| row_count, crs | how many rows, and the coordinate system |
| date_from, date_to | the period the data describes |
| updated, checked | when the data last changed, and when its source was last checked |
| file, size | the whole dataset in one file; empty when it is only published in parts |
| n_parts, parts_glob, total_size | how many files it is split into, the address that reads them all (S3, anonymous endpoint s3.geomermaids.com), and the bytes of everything |
| index_file, index_about | for a dataset of many files, the file listing them |
| tiles, tiles_layers | a PMTiles archive for maps |
| columns | the columns' names, types and, where the publisher gives them, meanings |
| license, attribution | the terms, and the credit to show |
| guide, url | the dataset's guide for assistants, and its STAC collection |
| catalog, catalog_url | the catalog it belongs to |

Overture Maps and NAIP are linked from the root catalog but are not in this
index: their catalogs are their publishers'.

Source: {REPO_URL}, scripts/catalog_index.py.
"""


def published() -> set[str]:
    """The names in the published index; none before its first publish."""
    try:
        with urllib.request.urlopen(f"{PUBLIC_BASE}/{PREFIX}/datasets.json?t={int(time.time())}", timeout=60) as r:
            return {d["ref"] for d in json.load(r)["datasets"]}
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return set()
        raise


def shrunk(before: set[str], now: set[str]) -> list[str]:
    """The catalogs that lost too many of their published datasets."""
    out = []
    for prefix in sorted({r.split("/")[0] for r in before}):
        had = {r for r in before if r.startswith(f"{prefix}/")}
        lost = had - now
        if len(lost) > max(MAX_DROP_COUNT, len(had) * MAX_DROP) or lost == had:
            out.append(f"{prefix}: {len(lost)} of {len(had)} datasets gone")
    return out


def problems(rows: list[dict], prefixes: list[str]) -> list[str]:
    bad = [f"{p}: no dataset" for p in prefixes if not any(r["ref"].startswith(f"{p}/") for r in rows)]
    for r in rows:
        if not (r["file"] or r["parts"]):
            bad.append(f"{r['ref']}: no file")
        if (n := r.pop("_expected")) is not None and n != len(r["parts"]):
            bad.append(f"{r['ref']}: {len(r['parts'])} parts, its catalog says {n}")
        if not r["guide"]:
            bad.append(f"{r['ref']}: no guide")
    return bad


def uncovered() -> list[str]:
    known = {p for p, _, _ in catalog_root.DATASETS}
    return ([f"{p}: in catalog_root.DATASETS, not in COVERS" for p in sorted(known - set(COVERS))]
            + [f"{p}: in COVERS, not in catalog_root.DATASETS" for p in sorted(set(COVERS) - known)])


def build(dest: Path, *, allow_drop: bool) -> None:
    if bad := uncovered():
        sys.exit("\n".join(bad))
    prefixes = [p for p, _, _ in catalog_root.DATASETS]
    unpublished: set[str] = set()
    rows = [row(c) for c in walk(prefixes, unpublished)]
    unique_refs(rows)
    before, now = published(), {r["ref"] for r in rows}
    for ref in sorted(before - now):
        print(f"  gone: {ref}")
    if bad := problems(rows, [p for p in prefixes if p not in unpublished]):
        sys.exit("\n".join(bad[:40]))
    if (bad := shrunk(before, now)) and not allow_drop:
        sys.exit("\n".join([*bad, "not written (--allow-drop if it is meant)"]))
    write(rows, dest)
    print(f"{len(rows):,} datasets ({len(now - before):,} new), {sum(r['n_parts'] for r in rows):,} parts, "
          f"{len(prefixes)} catalogs")
    for name in FILES:
        print(f"  {name}: {(dest / name).stat().st_size / 1e6:.2f} MB")


def upload(tree: Path, remote: str, *, dry_run: bool) -> None:
    for name, media in FILES.items():
        cmd = ["rclone", "copyto", "--ignore-times", "--header-upload", "Cache-Control: public, max-age=300",
               "--header-upload", f"Content-Type: {media}", str(tree / name), f"{remote}/{PREFIX}/{name}"]
        print(f"  $ {' '.join(cmd)}")
        if not dry_run:
            subprocess.run(cmd, check=True)


# ------------------------------------------------------------------ search

STOP = {"the", "of", "in", "and", "for", "a", "an", "on", "to", "by", "with", "data", "dataset", "layer", "map"}


def words(text: str) -> list[str]:
    """Lower case, no accents, plurals folded (zones, zone)."""
    text = unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode().lower()
    return [w[:-1] if len(w) > 3 and w.endswith("s") and not w.endswith("ss") else w
            for w in re.findall(r"[a-z0-9]+", text)]


def search(tree: Path, query: str, limit: int = 8) -> list[tuple[float, dict, list[dict], list[str]]]:
    """The reference ranking for a reader of datasets.json: whole words, the
    title first, and the words it did not find, so that a reader can say that
    nothing matches instead of showing the least bad."""
    typed = {}
    for t in re.findall(r"[^\W_]+", query):
        for w in words(t):
            typed.setdefault(w, t)
    asked = [w for w in typed if w not in STOP]
    phrase = " ".join(words(query))
    out = []
    for d in json.loads((tree / "datasets.json").read_text())["datasets"]:
        covers = set(words(d["covers"]))
        fields = [(6, set(words(d["title"]))),
                  (4, set(words(" ".join([*d.get("keywords", []), d.get("theme", "")])))),
                  (4, set(words(d["catalog"]))),
                  (3, set(words(" ".join(d.get("columns", []))))),
                  (2, set(words(d.get("about", ""))))]
        places = [(p, set(words(p["title"]))) for p in d.get("parts", [])]
        score, subject, missing, by_place = 0.0, 0, [], []
        # "New Mexico" is the state, not Mexico: a place of several words,
        # written in full, is taken whole. A raster's files are years or
        # tiles, not places.
        raster = d["kind"] == "raster"
        full = "" if raster else max((n for p, _ in places if " " in (n := " ".join(words(re.split(r"[,(]", p["title"])[0])))
                    and f" {n} " in f" {phrase} "), key=len, default="")
        for w in asked:
            if w in full.split():
                score += 4
                by_place.append(w)
                continue
            hits = [weight for weight, bag in fields if w in bag]
            if w in covers:
                score += 4
            elif hits:
                # The best field, and a little for each other one that agrees.
                score += max(hits) + (sum(hits) - max(hits)) / 10
                subject += 1
            elif any(w in bag for _, bag in places):
                score += 4
                by_place.append(w)
            else:
                missing.append(w)
        # A column's own name, typed as it is (TOWN_ID). Not a plain word: the
        # dataset about elevation comes before one with an elevation column.
        if (not asked or re.search(r"[_\d]", query)) and query.strip().lower() in (c.lower() for c in d.get("columns", [])):
            score += 10
        # The right place with none of the subject is not an answer.
        if not score or (missing and not subject):
            continue
        here = [p for p, bag in places if by_place and all(w in bag for w in by_place)
                and (not full or " ".join(words(re.split(r"[,(]", p["title"])[0])) == full)]
        if raster:  # the year or the tile asked for, even when the title has it too
            here = [p for p, _ in places if p["key"].lower() in typed] or here
        # Between equals, the wider dataset (the country's schools before one
        # state's), then the shorter title.
        score = score * (1 - len(missing) / max(len(asked), 1)) - len(words(d["title"])) / 50
        if not d["covers"].endswith(", United States"):
            score += 2.5
        out.append((score, d, here, [typed[w] for w in missing]))
    return sorted(out, key=lambda x: (-x[0], x[1]["ref"]))[:limit]


# ------------------------------------------------------------------- check

def check() -> int:
    """Every catalog has its place in COVERS, and every workflow that publishes
    one is a workflow the index and the status page follow."""
    folder = REPO / ".github" / "workflows"
    names = {m[1].strip() for f in folder.glob("*.yml") if f.name.startswith("dataset-") or f.name == "nightly.yml"
             if (m := re.search(r"^name:(.*)$", f.read_text(), re.M))}
    bad = uncovered()
    for follower in ("catalog-index.yml", "status.yml"):
        text = (folder / follower).read_text()
        listed = set(re.findall(r"^      - ([\w-]+)$", text.split("workflows:")[1].split("types:")[0], re.M))
        bad += [f"{follower} does not follow {n}" for n in sorted(names - listed)]
        bad += [f"{follower} follows {n}, which does not exist" for n in sorted(listed - names)]
    print("\n".join(bad) or f"{len(COVERS)} catalogs, {len(names)} publishing workflows, all known")
    return int(bool(bad))


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build", help="read the published catalogs and write the index")
    b.add_argument("--dest", type=Path, default=REPO / "out" / "index")
    b.add_argument("--allow-drop", action="store_true", help="datasets were removed on purpose")
    u = sub.add_parser("upload", help="copy a built index to the bucket")
    u.add_argument("tree", type=Path)
    u.add_argument("--remote", default="parquetry:parquetry")
    u.add_argument("--dry-run", action="store_true")
    s = sub.add_parser("search", help="try a search on a built index")
    s.add_argument("tree", type=Path)
    s.add_argument("query")
    sub.add_parser("check", help="check that every catalog and publishing workflow is known (offline)")
    args = p.parse_args()
    if args.cmd == "build":
        build(args.dest, allow_drop=args.allow_drop)
    elif args.cmd == "upload":
        upload(args.tree, args.remote, dry_run=args.dry_run)
    elif args.cmd == "check":
        sys.exit(check())
    else:
        for score, d, here, missing in search(args.tree, args.query):
            print(f"{score:5.1f}  {d['ref']}  {d['title']}" + (f"  [no: {', '.join(missing)}]" if missing else ""))
            for part in here[:3]:
                print(f"         {part['title']}  {part['href']}")


if __name__ == "__main__":
    main()
