#!/usr/bin/env python3
"""
The Sentinel-2 squares (MGRS tiles) the scene index holds, as GeoParquet and
PMTiles, for map pickers: one polygon per square, with its id.

  sentinel-2/grid/mgrs.parquet   GeoParquet 2.0: mgrs_tile, epsg, geometry (OGC:CRS84)
  sentinel-2/grid/mgrs.pmtiles   layer `mgrs`, property `mgrs_tile`
  sentinel-2/grid/grid.json      squares, the sha256 of their sorted ids, sizes, sha256

The set of squares is read from the index (sentinel2_index.py, the `tile`
column of every year: 1.2 MB of reads). Each outline is computed, not taken
from the scenes: a Sentinel-2 square is 10,980 pixels of 10 m in its UTM zone,
109.8 km on a side, from the west edge of its MGRS 100 km square and down
from its north edge, so it overlaps its east and south neighbours by 9.8 km
(the bands' proj:transform, give or take 40 m). The scenes' boxes are lon/lat
boxes around the imaged part, wider than the square and often a part of it.

The MGRS letters give the 100 km square's easting and its northing modulo
2,000 km; the centre of the square's least empty scene picks the northing,
and must then fall inside the square. Each edge is cut into 20 segments
before it is projected (DuckDB spatial, PROJ), and a square across the
antimeridian (zones 1 and 60) is split in two at 180 degrees. Every build
also checks that the box of every scene of the newest year lies within its
square's lon/lat bounds, to 0.02 degrees.

The grid changes only when a square appears in or leaves the index: `check`
compares the ids with the published grid.json (about 20 s) and the workflow
builds only when they differ.

Usage:
  python3 scripts/datasets/sentinel2_grid.py check                 # changed=true|false
  python3 scripts/datasets/sentinel2_grid.py build --out-dir grid
  python3 scripts/datasets/sentinel2_grid.py publish --out-dir grid --remote parquetry:parquetry/sentinel-2
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from datasets import pmtiles  # noqa: E402
from datasets.sentinel2_index import ATTRIBUTION, PUBLIC as INDEX_URL  # noqa: E402

GRID_URL = INDEX_URL.rsplit("/", 1)[0] + "/grid"
LAYER = "mgrs"
PROPERTY = "mgrs_tile"
# Geobox draws outlines from zoom 4 and labels from 7; 8 keeps the edges sharp
# a few zooms past that, overzoomed. Zoom 0 is one tile of every square, over
# the tile size cap.
ZOOMS = (1, 8)
SIZE = 109_800          # metres: 10,980 pixels of 10 m
STEPS = 20              # segments per edge before projecting
SLACK = 0.02            # degrees: a scene box may pass the square by this much
COLUMNS = "ABCDEFGH", "JKLMNPQR", "STUVWXYZ"
ROWS = "ABCDEFGHJKLMNPQRSTUV"


def sha256(path: Path) -> str:
    return pmtiles.sha256(path)


def year_urls() -> list[str]:
    """The year files with scenes, at URLs carrying their sha256: right after an
    upload the edge may still serve the previous index.json or file for five
    minutes, never an older copy of a URL it has not seen."""
    with urllib.request.urlopen(f"{INDEX_URL}/index.json?t={dt.datetime.now().timestamp():.0f}",
                                timeout=60) as r:
        index = json.load(r)
    return [f"{INDEX_URL}/year={y}/scenes.parquet?v={e['sha256'][:16]}"
            for y, e in sorted(index["years"].items()) if e["rows"]]


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs; INSTALL spatial; LOAD spatial;")
    return con


def squares(con: duckdb.DuckDBPyConnection, urls: list[str]) -> list[tuple[str, float, float]]:
    """Each square in the index, with the centre of its least empty scene (one scene,
    not an average: the centres of a square across the antimeridian average to 0)."""
    return con.execute(f"""
        SELECT tile, c.lon, c.lat FROM (
            SELECT tile, arg_min({{'lon': lon, 'lat': lat}}, nodata_percent) AS c
            FROM read_parquet({urls}, hive_partitioning = false) GROUP BY tile)
        ORDER BY tile""").fetchall()


def tile_ids(con: duckdb.DuckDBPyConnection, urls: list[str]) -> list[str]:
    return [r[0] for r in con.execute(
        f"SELECT DISTINCT tile FROM read_parquet({urls}, hive_partitioning = false) "
        f"ORDER BY tile").fetchall()]


def ids_sha(ids: list[str]) -> str:
    return hashlib.sha256("\n".join(ids).encode()).hexdigest()


def published() -> dict | None:
    try:
        with urllib.request.urlopen(f"{GRID_URL}/grid.json?t={dt.datetime.now().timestamp():.0f}",
                                    timeout=60) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise


def epsg_of(tile: str) -> int:
    zone, band = int(tile[:2]), tile[2]
    return (32600 if band >= "N" else 32700) + zone


def corner(tile: str, centre_xy: tuple[float, float]) -> tuple[int, int]:
    """The 100 km square's west easting and north northing, in its zone's UTM."""
    zone, col, row = int(tile[:2]), tile[3], tile[4]
    east = (COLUMNS[(zone - 1) % 3].index(col) + 1) * 100_000
    north_mod = ((ROWS.index(row) - (5 if zone % 2 == 0 else 0)) % 20) * 100_000
    x, y = centre_xy
    # The 2,000 km cycle: the candidate whose square holds the scenes' centre.
    k = round((y - 50_000 - north_mod) / 2_000_000)
    south = north_mod + k * 2_000_000
    if not (east - 1_000 <= x <= east + SIZE + 1_000 and south - SIZE + 100_000 - 1_000 <= y
            <= south + 100_000 + 1_000):
        sys.exit(f"{tile}: the scenes' centre {x:.0f} {y:.0f} is outside the square "
                 f"from the MGRS letters ({east}, {south + 100_000})")
    return east, south + 100_000


def ring(west: int, north: int) -> str:
    """The square's outline in UTM, each edge cut in STEPS, as WKT."""
    e, s = west + SIZE, north - SIZE
    pts = ([(west + (e - west) * i / STEPS, north) for i in range(STEPS)]
           + [(e, north - (north - s) * i / STEPS) for i in range(STEPS)]
           + [(e - (e - west) * i / STEPS, s) for i in range(STEPS)]
           + [(west, s + (north - s) * i / STEPS) for i in range(STEPS)])
    pts.append(pts[0])
    return "POLYGON((" + ", ".join(f"{x:.1f} {y:.1f}" for x, y in pts) + "))"


def clip(points: list[tuple[float, float]], keep_west: bool) -> list[tuple[float, float]]:
    """Sutherland-Hodgman against x = 180, on a ring whose longitudes run past it."""
    inside = (lambda p: p[0] <= 180) if keep_west else (lambda p: p[0] >= 180)
    out = []
    for a, b in zip(points, points[1:] + points[:1]):
        if inside(b):
            if not inside(a):
                out.append((180.0, a[1] + (b[1] - a[1]) * (180 - a[0]) / (b[0] - a[0])))
            out.append(b)
        elif inside(a):
            out.append((180.0, a[1] + (b[1] - a[1]) * (180 - a[0]) / (b[0] - a[0])))
    return out


def wkt_ring(points: list[tuple[float, float]]) -> str:
    pts = points + points[:1]
    return "((" + ", ".join(f"{x:.6f} {y:.6f}" for x, y in pts) + "))"


def lonlat(points: list[tuple[float, float]]) -> str:
    """The projected ring as WKT, split at the antimeridian when it crosses it."""
    points = points[:-1]
    lons = [p[0] for p in points]
    if max(lons) - min(lons) < 180:
        return "POLYGON" + wkt_ring(points)
    unwrapped = [(x + 360 if x < 0 else x, y) for x, y in points]
    west = clip(unwrapped, keep_west=True)
    east = [(x - 360, y) for x, y in clip(unwrapped, keep_west=False)]
    return "MULTIPOLYGON(" + wkt_ring(west) + ", " + wkt_ring(east) + ")"


def build(out: Path) -> dict:
    out.mkdir(parents=True, exist_ok=True)
    con = connect()
    urls = year_urls()
    found = squares(con, urls)
    print(f"  {len(found):,} squares in the index", flush=True)
    rows = []
    for zone_epsg in sorted({epsg_of(t) for t, _, _ in found}):
        group = [(t, x, y) for t, x, y in found if epsg_of(t) == zone_epsg]
        # The scenes' centres in the zone's UTM, then each square's outline back to lon/lat.
        xy = con.execute(
            "SELECT ST_X(g), ST_Y(g) FROM (SELECT ST_Transform(ST_Point(unnest($1), unnest($2)), "
            "'EPSG:4326', $3, always_xy := true) AS g)",
            [[x for _, x, _ in group], [y for _, _, y in group], f"EPSG:{zone_epsg}"]).fetchall()
        rings = [ring(*corner(t, c)) for (t, _, _), c in zip(group, xy)]
        coords = con.execute(
            "SELECT ST_AsGeoJSON(ST_Transform(ST_GeomFromText(unnest($1)), $2, 'EPSG:4326', "
            "always_xy := true))", [rings, f"EPSG:{zone_epsg}"]).fetchall()
        for (t, _, _), (gj,) in zip(group, coords):
            pts = [tuple(p) for p in json.loads(gj)["coordinates"][0]]
            rows.append((t, zone_epsg, lonlat(pts)))
    con.execute("CREATE TABLE grid (mgrs_tile VARCHAR, epsg INTEGER, wkt VARCHAR)")
    con.executemany("INSERT INTO grid VALUES (?, ?, ?)", rows)
    check_scenes(con, urls[-1])
    parquet = out / "mgrs.parquet"
    con.execute(f"""COPY (SELECT mgrs_tile, epsg, ST_GeomFromText(wkt) AS geometry FROM grid
                         ORDER BY mgrs_tile)
                   TO '{parquet}' (FORMAT PARQUET, COMPRESSION ZSTD, GEOPARQUET_VERSION 'V2')""")
    # tylertoo wants a feature across the antimeridian split into features: the
    # tiles get one per part, both with the square's id; the GeoParquet keeps one
    # MultiPolygon per square.
    parts = out / "mgrs.parts.parquet"
    con.execute(f"""COPY (SELECT mgrs_tile, unnest(ST_Dump(ST_GeomFromText(wkt))).geom AS geometry
                          FROM grid ORDER BY mgrs_tile)
                    TO '{parts}' (FORMAT PARQUET, GEOPARQUET_VERSION 'V2')""")
    tiles = pmtiles.tile(parts, out / "mgrs.pmtiles", layer=LAYER, min_zoom=ZOOMS[0],
                         max_zoom=ZOOMS[1], properties=[PROPERTY])
    parts.unlink()
    ids = [r[0] for r in rows]
    grid = {
        "built": dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "squares": len(ids), "ids_sha256": ids_sha(sorted(ids)),
        "attribution": ATTRIBUTION,
        "files": {
            "parquet": {"file": parquet.name, "rows": len(ids), "bytes": parquet.stat().st_size,
                        "sha256": sha256(parquet)},
            "pmtiles": {"file": tiles["file"], "layer": LAYER, "properties": [PROPERTY],
                        "zooms": list(ZOOMS), "bytes": tiles["bytes"], "sha256": tiles["sha256"],
                        "tylertoo": tiles["tylertoo"]},
        },
    }
    (out / "grid.json").write_text(json.dumps(grid, indent=2) + "\n")
    print(f"  mgrs.parquet {grid['files']['parquet']['bytes'] / 1e6:.1f} MB, "
          f"mgrs.pmtiles {tiles['bytes'] / 1e6:.1f} MB", flush=True)
    return grid


def check_scenes(con: duckdb.DuckDBPyConnection, url: str) -> None:
    """Every scene box of a year (not across the antimeridian) within its square's bounds."""
    bad = con.execute(f"""
        WITH b AS (SELECT mgrs_tile, ST_XMin(g) AS x0, ST_YMin(g) AS y0, ST_XMax(g) AS x1,
                          ST_YMax(g) AS y1
                   FROM (SELECT mgrs_tile, ST_GeomFromText(wkt) AS g FROM grid)
                   WHERE ST_XMax(g) - ST_XMin(g) < 180),
             s AS (SELECT tile, min(west) AS w, min(south) AS so, max(east) AS e, max(north) AS n
                   FROM read_parquet('{url}', hive_partitioning = false) WHERE east >= west
                   GROUP BY tile)
        SELECT tile, w, so, e, n, x0, y0, x1, y1 FROM s JOIN b ON b.mgrs_tile = s.tile
        WHERE w < x0 - {SLACK} OR so < y0 - {SLACK} OR e > x1 + {SLACK} OR n > y1 + {SLACK}
        """).fetchall()
    missing = con.execute(f"""
        SELECT count(DISTINCT tile) FROM read_parquet('{url}', hive_partitioning = false)
        WHERE tile NOT IN (SELECT mgrs_tile FROM grid)""").fetchone()[0]
    if bad or missing:
        sys.exit(f"scene boxes outside their square ({len(bad)}), first: {bad[:3]}; "
                 f"squares of {url} not in the grid: {missing}")
    print(f"  every scene box of {url.split('?')[0].rsplit('/', 2)[-2]} is within its square",
          flush=True)


def check() -> bool:
    con = connect()
    ids = tile_ids(con, year_urls())
    pub = published()
    changed = pub is None or pub["ids_sha256"] != ids_sha(ids)
    print(f"  {len(ids):,} squares in the index; published grid: "
          f"{pub['squares'] if pub else 'none'}; changed: {str(changed).lower()}", flush=True)
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a") as f:
            f.write(f"changed={str(changed).lower()}\n")
    return changed


def publish(out: Path, remote: str) -> None:
    """The two files, each checked against grid.json, then grid.json."""
    grid = json.loads((out / "grid.json").read_text())
    cache = ["--header-upload", "Cache-Control: public, max-age=300", "--ignore-times"]
    for f in grid["files"].values():
        path = out / f["file"]
        if sha256(path) != f["sha256"]:
            sys.exit(f"{path}: not the file grid.json describes")
        subprocess.run(["rclone", "copyto", str(path), f"{remote}/grid/{f['file']}", *cache],
                       check=True)
    subprocess.run(["rclone", "copyto", str(out / "grid.json"), f"{remote}/grid/grid.json", *cache,
                    "--header-upload", "Content-Type: application/json"], check=True)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check")
    b = sub.add_parser("build")
    b.add_argument("--out-dir", type=Path, required=True)
    u = sub.add_parser("publish")
    u.add_argument("--out-dir", type=Path, required=True)
    u.add_argument("--remote", required=True)
    a = p.parse_args()
    if a.cmd == "check":
        check()
    elif a.cmd == "build":
        build(a.out_dir)
    else:
        publish(a.out_dir, a.remote)


if __name__ == "__main__":
    main()
