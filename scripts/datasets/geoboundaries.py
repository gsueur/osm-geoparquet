#!/usr/bin/env python3
"""
geoBoundaries (gbOpen) as GeoParquet, per level and per country, with PMTiles.

geoBoundaries (www.geoboundaries.org, William & Mary geoLab) publishes
administrative boundaries for every country, mostly from the national
agencies that draw them, down to ADM5 where the source goes that deep. It
ships one GeoJSON per country and level, plus a world composite (CGAZ) of
ADM0 to ADM2. This writes, for the current annual release:

  <out>/ADM<n>.parquet                 level n, every country, one file
  <out>/ADM<n>.pmtiles                 the same as vector tiles
  <out>/country=<iso3>/ADM<n>.parquet  level n, one country
  <out>/CGAZ_ADM<n>.parquet|.pmtiles   the world composite, n = 0, 1, 2
  <out>/_manifest.json                 release, counts, sizes, sha256, licences
  <out>/ATTRIBUTION.txt

<out> is published as geoboundaries/<release>/ (9.0 for the 2026 release).
GAUL (gaul/) stays the harmonised world layer; this one adds the levels
below 2, the national sources, and per-boundary provenance.

Columns. The five fields geoBoundaries standardises keep their names
(shapeName, shapeISO, shapeID, shapeGroup, shapeType). The parent units come
next, ADM0_ID, ADM0_NAME and down to the level above, wherever the source
file has them (most do; a few deep levels do not, and their columns are
empty). Other source columns vary from file to file (Name, NAME, OBJECTID,
Shape_Leng...) and are dropped. Each row then carries its boundary's
metadata record: boundaryID, boundaryCanonical (the local name of the level,
"Department" for France ADM2), boundaryYearRepresented, boundarySource,
boundaryLicense, licenseSource, boundarySourceURL, buildDate and Continent,
so the licence of a row travels with it. shapeGroup is set to the country
the file belongs to (its metadata's boundaryISO), which is also the
partition key.

Licences are per boundary. Most are CC BY, CC0, public domain or national
open licences; some are share-alike (ODbL, CC BY-SA), kept with their
licence on every row. Boundaries licensed "Other - Direct Permission" (the
source gave geoBoundaries permission, not us) are left out, and so are their
rows in CGAZ (RESTRICTED).

Geometry is lon/lat (OGC:CRS84), MultiPolygon. Invalid polygons are repaired
with ST_MakeValid, keeping the polygonal part, and counted in the manifest.
Sorted on a Hilbert curve, bbox covering, row groups cut at 4 MiB of
geometry, verified (gaul.write_layer, gaul.verify).

Downloads name this builder in their User-Agent, four at a time, and are
checked against the release's sha256 list (files.json).

Usage:
  python3 scripts/datasets/geoboundaries.py release            # current release, as JSON
  python3 scripts/datasets/geoboundaries.py build --work-dir <tmp> --out-dir out/geoboundaries
  python3 scripts/datasets/geoboundaries.py build ... --country FRA --country CHE --no-tiles   # a test
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb

# GDAL refuses a GeoJSON feature over 200 MB by default; a country outline at
# full resolution goes past that (first full build, 2027-01-01).
os.environ.setdefault("OGR_GEOJSON_MAX_OBJ_SIZE", "0")

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from datasets import pmtiles  # noqa: E402
from datasets.gaul import verify, write_layer  # noqa: E402

SITE = "https://www.geoboundaries.org"
AVAILABILITY = f"{SITE}/api/catalog/availability"
USER_AGENT = "parquetry-builder (+https://github.com/gsueur/osm-geoparquet)"
LEVELS = [f"ADM{n}" for n in range(6)]
CGAZ_LEVELS = ["ADM0", "ADM1", "ADM2"]
PARTITION_KEY = "country"
RESTRICTED = re.compile(r"direct permission|non-?commercial|\bnc\b", re.IGNORECASE)
SHARE_ALIKE = re.compile(r"share-?alike|\bsa\b|odbl|open database", re.IGNORECASE)
STANDARD = ["shapeName", "shapeISO", "shapeID", "shapeGroup", "shapeType"]
META = ["boundaryID", "boundaryCanonical", "boundaryYearRepresented", "boundarySource",
        "boundaryLicense", "licenseSource", "boundarySourceURL", "buildDate", "Continent"]
CITATION = ("Runfola, D. et al. (2020) geoBoundaries: A global database of political "
            "administrative boundaries. PLoS ONE 15(4): e0231866. "
            "https://doi.org/10.1371/journal.pone.0231866")

# PMTiles: (min zooms to try, lowest first; max zoom). tylertoo refuses a
# zoom whose tiles go over the size cap, so each level steps up until it
# fits; the manifest records where it stopped.
TILES = {
    "ADM0": ([0, 1, 2], 10), "ADM1": ([0, 1, 2, 3], 10), "ADM2": ([2, 3, 4, 5, 6], 10),
    "ADM3": ([4, 5, 6, 7, 8, 9, 10], 11), "ADM4": ([5, 6, 7, 8, 9, 10], 11),
    "ADM5": ([6, 7, 8, 9, 10], 11),
}
TILE_PROPS = ["shapeName", "shapeID", "shapeGroup", "shapeISO", "Continent"]


# ---------- source ----------

def get(url: str, dest: Path | None = None, *, attempts: int = 5):
    """GET with retries. To dest when given (streamed), else parsed JSON."""
    for i in range(attempts):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=600) as r:
                if dest is None:
                    return json.load(r)
                tmp = dest.with_suffix(dest.suffix + ".part")
                with tmp.open("wb") as f:
                    while chunk := r.read(1 << 20):
                        f.write(chunk)
                tmp.replace(dest)
                return dest
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            if i == attempts - 1:
                raise RuntimeError(f"{url}: {e}") from e
            time.sleep(5 * 2 ** i)


def release() -> dict:
    """The current annual release: version, snapshot and when it was published."""
    r = get(AVAILABILITY)["currentRelease"]
    return {"version": r["version"], "snapshot": r["snapshotId"], "published": r["publishedAt"],
            "files_url": r["filesURL"], "boundaries": r["boundaryCount"]}


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()


def fetch(entry: dict, src: Path) -> Path:
    dest = src / entry["path"]
    dest.parent.mkdir(parents=True, exist_ok=True)
    if not (dest.is_file() and dest.stat().st_size == entry["bytes"] and sha256(dest) == entry["sha256"]):
        get(entry["url"], dest)
        if sha256(dest) != entry["sha256"]:
            raise RuntimeError(f"{entry['path']}: sha256 differs from files.json")
    return dest


def boundaries(files: list[dict], countries: list[str] | None) -> list[dict]:
    """One entry per country and level: its GeoJSON and metadata entries."""
    by_path = {f["path"]: f for f in files}
    out = []
    for f in files:
        m = re.fullmatch(r"gbOpen/([A-Z]{3})/(ADM\d)/geoBoundaries-\1-\2\.geojson", f["path"])
        if not m or (countries and m[1] not in countries):
            continue
        meta = by_path.get(f["path"].replace(".geojson", "-metaData.json"))
        if meta is None:
            sys.exit(f"{f['path']}: no metadata file in the release")
        out.append({"iso": m[1], "level": m[2], "geojson": f, "meta": meta})
    return sorted(out, key=lambda b: (b["level"], b["iso"]))


# ---------- load ----------

def parent_columns(level: str) -> list[str]:
    return [f"ADM{k}_{x}" for k in range(int(level[3])) for x in ("ID", "NAME")]


def load(con, b: dict, path: Path, meta: dict) -> tuple[int, int]:
    """Insert one boundary file into src_<level>. Returns (rows, repaired)."""
    level = b["level"]
    con.execute(f"CREATE OR REPLACE TEMP TABLE one AS SELECT * FROM ST_Read('{path.as_posix()}')")
    have = {c[0].upper(): c[0] for c in con.execute("DESCRIBE one").fetchall()}
    missing = [c for c in STANDARD if c.upper() not in have]
    if missing:
        sys.exit(f"{b['iso']} {level}: no {missing} column")

    def col(name: str) -> str:
        src = have.get(name.upper())
        return f'CAST("{src}" AS VARCHAR)' if src else "CAST(NULL AS VARCHAR)"

    meta_sql = ", ".join(
        f"TRY_STRPTIME(?, '%b %d, %Y')::DATE AS {k}" if k == "buildDate" else f"CAST(? AS VARCHAR) AS {k}"
        for k in META)
    values = [meta.get(k) or None for k in META]
    rows, repaired = con.execute("""
        SELECT count(*), count(*) FILTER (WHERE NOT ST_IsValid(geom)) FROM one""").fetchone()
    cols = [f"{col(c)} AS {c}" for c in STANDARD if c != "shapeGroup"]
    con.execute(f"""
        INSERT INTO src_{level} BY NAME
        SELECT {', '.join(cols)}, '{b['iso']}' AS shapeGroup,
               {', '.join(f'{col(c)} AS {c}' for c in parent_columns(level)) + ',' if level != 'ADM0' else ''}
               {', '.join(f'x.{k}' for k in META)},
               ST_Multi(CASE WHEN ST_IsValid(geom) THEN geom
                             ELSE ST_CollectionExtract(ST_MakeValid(geom), 3) END) AS geom
        FROM one, (SELECT {meta_sql}) x
        WHERE geom IS NOT NULL
    """, values)
    return rows, repaired


def create_level(con, level: str) -> None:
    cols = ", ".join(f"{c} VARCHAR" for c in STANDARD + parent_columns(level))
    meta = ", ".join(f"{k} {'DATE' if k == 'buildDate' else 'VARCHAR'}" for k in META)
    con.execute(f"CREATE TABLE src_{level} ({cols}, {meta}, geom GEOMETRY)")


# ---------- write ----------

def write_partitions(con, level: str, names: dict[str, str], out_dir: Path) -> dict:
    """country=<iso3>/<level>.parquet, one per shapeGroup."""
    keys = [r[0] for r in con.execute(
        f"SELECT DISTINCT shapeGroup FROM src_{level} ORDER BY 1").fetchall()]
    entries = []
    for key in keys:
        e = write_layer(con, level, f"SELECT * FROM src_{level} WHERE shapeGroup = '{key}'",
                        SITE, out_dir, out=out_dir / f"{PARTITION_KEY}={key}" / f"{level}.parquet",
                        quiet=True)
        entries.append({"country": key, "names": [names.get(key, key)], "features": e["features"],
                        "bytes": e["bytes"], "row_groups": e["row_groups"],
                        "largest_row_group_bytes": e["largest_row_group_bytes"],
                        "sha256": e["sha256"]})
    total = sum(e["bytes"] for e in entries)
    print(f"  {level}: {len(entries)} per-country files, {total / 1e6:.1f} MB")
    return {"name": level, "key": PARTITION_KEY, "column": "shapeGroup",
            "files": len(entries), "bytes": total, "entries": entries}


def tile(out_dir: Path, name: str, level: str) -> dict:
    zooms, hi = TILES[level]
    src = out_dir / f"{name}.parquet"
    for lo in zooms:
        try:
            entry = pmtiles.tile(src, src.with_suffix(".pmtiles"), layer=name.lower(),
                                 min_zoom=lo, max_zoom=hi, properties=TILE_PROPS)
        except SystemExit as e:
            print(f"  {name}: z{lo} too dense ({e}), trying higher")
            continue
        print(f"  {entry['file']}: z{lo}-{hi}, {entry['tiles']:,} tiles, {entry['bytes'] / 1e6:.1f} MB")
        return {"name": name, **entry}
    sys.exit(f"{name}: no min zoom in {zooms} keeps every feature")


def attribution(rel: dict, licences: dict[str, int], dropped: list[str]) -> str:
    lic = "\n".join(f"  {n:>4}  {k}" for k, n in sorted(licences.items(), key=lambda t: -t[1]))
    return f"""\
# Data attribution

geoBoundaries {rel['version']} (gbOpen), published {rel['published'][:10]} by the
William & Mary geoLab at {SITE}, redistributed here as GeoParquet.

## Citation

  {CITATION}

## Licences

Each boundary keeps its source's licence, given on every row
(boundaryLicense, licenseSource) and in the boundary's metadata. Boundaries
in this release, by licence:

{lic}

Share-alike licences (ODbL, CC BY-SA) apply to the boundaries that carry
them: a work derived from those rows is shared under the same terms.
Left out because their licence is a permission granted to geoBoundaries,
not a public licence: {', '.join(dropped) or 'none'}. Their rows are also
removed from the CGAZ composite.

## What was changed here

Geometry is unchanged except where invalid, repaired with ST_MakeValid.
The five standard fields and the parent-unit columns are kept; other source
columns are dropped; each row gains its boundary's metadata record.
shapeGroup is the country of the file. CGAZ keeps its own columns.

## Source

  {AVAILABILITY} (release {rel['version']}, snapshot {rel['snapshot']})
  {rel['files_url']}
"""


def build(work: Path, out: Path, *, countries: list[str] | None, no_tiles: bool,
          cgaz: bool) -> None:
    rel = release()
    files = get(rel["files_url"])
    items = boundaries(files, countries)
    src = work / "src"
    print(f"geoBoundaries {rel['version']} ({rel['published'][:10]}): {len(items)} boundaries")

    with ThreadPoolExecutor(8) as ex:
        metas = list(ex.map(lambda b: json.loads(fetch(b["meta"], src).read_text()), items))
    keep, dropped = [], []
    for b, m in zip(items, metas):
        (dropped if RESTRICTED.search(m.get("boundaryLicense", "")) else keep).append((b, m))
    dropped_ids = sorted(f"{b['iso']}_{b['level']}" for b, _ in dropped)
    print(f"  left out (licence): {', '.join(dropped_ids) or 'none'}")
    with ThreadPoolExecutor(4) as ex:
        paths = list(ex.map(lambda bm: fetch(bm[0]["geojson"], src), keep))

    out.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(work / "gb.duckdb"))
    con.execute("INSTALL spatial; LOAD spatial;")
    levels = sorted({b["level"] for b, _ in keep})
    for level in levels:
        con.execute(f"DROP TABLE IF EXISTS src_{level}")
        create_level(con, level)
    names, repairs, licences, rows_by = {}, {}, {}, {}
    for (b, m), path in zip(keep, paths):
        n, fixed = load(con, b, path, m)
        names[b["iso"]] = m.get("boundaryName") or b["iso"]
        rows_by[f"{b['iso']}_{b['level']}"] = n
        if fixed:
            repairs[f"{b['iso']}_{b['level']}"] = fixed
        licences[m.get("boundaryLicense") or "unknown"] = licences.get(m.get("boundaryLicense") or "unknown", 0) + 1
    print(f"  loaded {sum(rows_by.values()):,} units, {sum(repairs.values())} geometries repaired")

    layers, partitions, tiles = [], [], []
    for level in levels:
        layers.append(write_layer(con, level, f"SELECT * FROM src_{level}", SITE, out,
                                  out=out / f"{level}.parquet"))
        partitions.append(write_partitions(con, level, names, out))

    cgaz_entries = []
    if cgaz:
        restricted = {(b["iso"], b["level"]) for b, _ in dropped}
        for level in CGAZ_LEVELS:
            entry = next(f for f in files if f["path"] == f"CGAZ/geoBoundariesCGAZ_{level}.gpkg")
            path = fetch(entry, src)
            gone = [iso for iso, lv in restricted if lv == level]
            where = f"WHERE shapeGroup IS NULL OR shapeGroup NOT IN ({', '.join(repr(i) for i in gone)})" if gone else ""
            con.execute(f"CREATE OR REPLACE TABLE cgaz_{level} AS SELECT * EXCLUDE (geom), "
                        f"ST_Multi(CASE WHEN ST_IsValid(geom) THEN geom ELSE "
                        f"ST_CollectionExtract(ST_MakeValid(geom), 3) END) AS geom "
                        f"FROM ST_Read('{path.as_posix()}') {where}")
            e = write_layer(con, f"CGAZ_{level}", f"SELECT * FROM cgaz_{level} WHERE geom IS NOT NULL",
                            entry["url"], out, out=out / f"CGAZ_{level}.parquet")
            e["left_out"] = sorted(gone)
            cgaz_entries.append(e)

    verify(con, out, [l["name"] for l in layers] + [e["name"] for e in cgaz_entries]
           + [f"{PARTITION_KEY}={e['country']}/{p['name']}" for p in partitions for e in p["entries"]])
    if not no_tiles:
        tiles = [tile(out, level, level) for level in levels]
        tiles += [tile(out, e["name"], e["name"].split("_")[1]) for e in cgaz_entries]

    (out / "ATTRIBUTION.txt").write_text(attribution(rel, licences, dropped_ids))
    (out / "_manifest.json").write_text(json.dumps({
        "state_name": f"geoBoundaries {rel['version']} (gbOpen)",
        "release": rel,
        "accessed": dt.datetime.now(dt.timezone.utc).date().isoformat(),
        "total_features": sum(l["features"] for l in layers),
        "themes": {l["name"]: l["features"] for l in layers + cgaz_entries},
        "boundaries": rows_by,
        "licences": licences,
        "share_alike": sorted(k for k, n in licences.items() if SHARE_ALIKE.search(k)),
        "left_out": dropped_ids,
        "repaired": repairs,
        "files": layers,
        "cgaz": cgaz_entries,
        "partitions": partitions,
        "pmtiles": tiles,
    }, indent=2) + "\n")
    print(f"  ATTRIBUTION.txt, _manifest.json -> {out}")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("release", help="print the current release as JSON")
    b = sub.add_parser("build", help="download, convert, tile and verify")
    b.add_argument("--work-dir", type=Path, required=True)
    b.add_argument("--out-dir", type=Path, required=True)
    b.add_argument("--country", action="append", help="only this ISO3 (repeatable; a test)")
    b.add_argument("--no-tiles", action="store_true")
    b.add_argument("--no-cgaz", action="store_true")
    args = p.parse_args()
    if args.cmd == "release":
        print(json.dumps(release(), indent=2))
        return
    build(args.work_dir, args.out_dir, countries=args.country, no_tiles=args.no_tiles,
          cgaz=not args.no_cgaz and not args.country)


if __name__ == "__main__":
    main()
