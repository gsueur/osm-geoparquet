#!/usr/bin/env python3
"""
GeoParquet tile index of GEM-15 (Google's elevation models at 15 m: a
terrain model and a surface model), for map pickers (Geobox's Elevation
page) and GDAL: which COG covers a place, in which UTM zone and grid,
without opening any of them. Metadata only; the tiles stay in Google's
public bucket climate-and-sustainability (range requests, CORS open).

  gem-15/index/gem15-tiles.parquet   one row per file: two per cell
  gem-15/index/gem15-tiles.pmtiles   the cells (layer `tiles`, z0-9), one
                                     feature per file, told apart by `product`
  gem-15/index/index.json            counts, sizes, sha256, when listed

The same columns as the 3DEP index (usgs_dem_index.py), so one reader serves
all three; the columns GEM-15 has no value for are null.

Source: the static STAC catalog beside the files
(gem-15/stac/catalog.json: one collection, a sub-catalog per 10 degree
group, one item per 1 degree cell, 13,485 cells on 2026-11-28). About half
the land: the Americas, Europe, Africa, India, South-East Asia and
Australia; most of Russia and China have no cell. A cell is named for its
south-west corner, `m` for minus: w5s45 is 5 E 45 N, wm72s42 is 72 W 42 N.
Each cell has two COGs, Float32, nodata NaN, WGS 84 / UTM (the zone of the
cell), heights in metres above EGM96 (the bucket's index.html), CC BY 4.0:

  dtm   terrain (bare earth), one band, about 180 MB
  dsm   surface (with buildings and trees), five bands, about 920 MB:
        1 the surface, 2 to 4 the 5th, 50th and 95th percentiles of the
        0.5 m heights inside each 15 m cell, 5 their standard deviation

A file's grid is 8,192 x 8,192 cells of 15 m (122.88 km a side), wider
than its 1 degree cell: outside the cell the values are NaN (checked on
w5s45), so the footprint is the cell, from the item's bbox, and
native_bbox the whole grid. Grids come from the items (proj:epsg,
proj:shape, proj:transform, file:size); a sample is checked against the
COG headers each build (`--check`), or the build fails. The catalog being
one release (its items carry one date), every item is read each run: about
13,800 small files.

Columns (see usgs_dem_index.py for the full list):
  tile_id          "gem15_dtm_w5s45", "gem15_dsm_w5s45"
  product          "gem15-dtm" or "gem15-dsm"
  published        the item's `updated` (the file's Last-Modified, TIMESTAMPTZ)
  url              the COG over HTTPS (GDAL GTI: -oo LOCATION_FIELD=url)
  file_size        bytes
  crs, epsg, proj4 EPSG:326xx or 327xx
  nodata           NaN
  pixel_size       15 (metres); width, height 8192
  native_bbox      the grid's extent in its UTM zone
  west, south, east, north, geometry, bbox   the 1 degree cell
  s3_url, project, acquired_start, acquired_end, thumbnail_url,
  min_elev, max_elev   null (the bucket is Google Cloud Storage:
                   gs://climate-and-sustainability/gem-15/...; the COGs
                   carry no statistics)

Attribution: GEM-15, Google, CC BY 4.0.

Usage:
  python3 scripts/datasets/gem15_index.py build --out-dir out/index [--check 25] [--groups 3]
  python3 scripts/datasets/gem15_index.py publish --out-dir out/index --remote parquetry:parquetry/gem-15
"""

from __future__ import annotations

import argparse
import concurrent.futures as cf
import datetime as dt
import json
import random
import re
import sys
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from datasets.usgs_dem_index import get, grid, header, publish, write, write_footprints

SOURCE = "https://storage.googleapis.com/climate-and-sustainability/gem-15"
STAC = f"{SOURCE}/stac/gem-15"
INDEX = "gem15-tiles"
KINDS = ("dtm", "dsm")
CELL = re.compile(r"w(m?)(\d{1,3})s(m?)(\d{1,2})$")
FILE = re.compile(re.escape(SOURCE) + r"/[pm]\d+_[pm]\d+/(wm?\d+sm?\d+)/(dtm|dsm)/zall/mosaic\.tif$")
PROPERTIES = ["tile_id", "product", "url", "epsg", "min_elev", "max_elev"]
ATTRIBUTION = "GEM-15, Google, CC BY 4.0."


def children(url: str, rel: str) -> list[str]:
    """The hrefs of a catalog's links of one kind, made absolute."""
    base = url.rsplit("/", 1)[0]
    return [f"{base}/{link['href'].removeprefix('./')}"
            for link in json.loads(get(url))["links"] if link["rel"] == rel]


def rows_of(item_url: str) -> list[dict]:
    """A cell's two rows, from its STAC item."""
    d = json.loads(get(item_url))
    cell = d["properties"]["gem:cell_id"]
    m = CELL.match(cell)
    west, south = (int(m[2]) * (-1 if m[1] else 1), int(m[4]) * (-1 if m[3] else 1))
    if [float(v) for v in d["bbox"]] != [west, south, west + 1, south + 1]:
        raise ValueError(f"bbox {d['bbox']} is not the cell {cell}")
    wkt = (f"POLYGON(({west} {south}, {west + 1} {south}, {west + 1} {south + 1}, "
           f"{west} {south + 1}, {west} {south}))")
    out = []
    for kind in KINDS:
        a = d["assets"][kind]
        f = FILE.match(a["href"])
        if not f or f[1] != cell or f[2] != kind:
            raise ValueError(f"an address this index does not know: {a['href']}")
        t, (h, w) = a["proj:transform"], a["proj:shape"]
        if t[1] or t[3] or t[0] != -t[4]:
            raise ValueError(f"a grid that is not square and north up: {t}")
        out.append({"tile_id": f"gem15_{kind}_{cell}", "product": f"gem15-{kind}", "project": None,
                    "acquired_start": None, "acquired_end": None,
                    "published": d["properties"].get("updated") or d["properties"]["datetime"],
                    "url": a["href"], "s3_url": None, "thumbnail_url": None,
                    "file_size": a["file:size"], "nodata": float("nan"),
                    "min_elev": None, "max_elev": None, "wkt": wkt}
                   | grid(a["proj:epsg"], t[0], [w, h],
                          [t[2], t[5] - h * t[0], t[2] + w * t[0], t[5]]))
    return out


def check_headers(rows: list[dict], n: int) -> None:
    """The items' grids against the COG headers, on n files per product."""
    sample = []
    for kind in KINDS:
        group = [r for r in rows if r["product"] == f"gem15-{kind}"]
        sample += random.Random(len(group)).sample(group, min(n, len(group)))

    def one(r):
        hd = header(r["url"])
        b = r["native_bbox"]
        want = [b["xmin"], b["ymin"], b["xmax"], b["ymax"]]
        problems = []
        if hd["epsg"] != r["epsg"]:
            problems.append(f"EPSG:{hd['epsg']} != {r['epsg']}")
        if hd["size"] != [r["width"], r["height"]] or hd["pixel"] != r["pixel_size"]:
            problems.append(f"grid {hd['size']} at {hd['pixel']} != "
                            f"{[r['width'], r['height']]} at {r['pixel_size']}")
        if any(abs(a - c) > 0.01 for a, c in zip(hd["extent"], want)):
            problems.append(f"extent {hd['extent']} != {want}")
        if hd["nodata"] is None or hd["nodata"] == hd["nodata"]:
            problems.append(f"nodata {hd['nodata']} is not NaN")
        return f"{r['tile_id']}: " + "; ".join(problems) if problems else None

    with cf.ThreadPoolExecutor(8) as ex:
        problems = [p for p in ex.map(one, sample) if p]
    if problems:
        sys.exit("the items disagree with the COG headers:\n  " + "\n  ".join(problems))
    print(f"  {len(sample)} items' grids are the ones in the COG headers", flush=True)


def build(out: Path, check: int, groups: int | None = None) -> None:
    out.mkdir(parents=True, exist_ok=True)
    catalogs = children(f"{STAC}/collection.json", "child")[:groups]
    with cf.ThreadPoolExecutor(32) as ex:
        items = [u for urls in ex.map(lambda c: children(c, "item"), catalogs) for u in urls]
        rows = [r for pair in ex.map(rows_of, items) for r in pair]
    print(f"  {len(catalogs):,} groups, {len(items):,} cells, {len(rows):,} files", flush=True)
    if not rows or len({r["tile_id"] for r in rows}) != len(rows):
        sys.exit("no cell, or a cell listed twice")
    if check:
        check_headers(rows, check)
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial;")
    files = {INDEX: write(con, rows, out / f"{INDEX}.parquet")}
    print(f"  {INDEX}.parquet: {files[INDEX]['rows']:,} rows, "
          f"{files[INDEX]['bytes'] / 1e6:.1f} MB", flush=True)
    tiles = f"{INDEX}-pmtiles"
    files[tiles] = write_footprints(con, out / f"{INDEX}.parquet", out / f"{INDEX}.pmtiles",
                                    "true", (0, 9), PROPERTIES)
    print(f"  {INDEX}.pmtiles: {files[tiles]['bytes'] / 1e6:.1f} MB", flush=True)
    (out / "index.json").write_text(json.dumps({
        "listed": dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": f"{SOURCE}/", "attribution": ATTRIBUTION, "cells": len(items),
        "tiles": len(rows), "bytes": sum(r["file_size"] for r in rows), "files": files},
        indent=1) + "\n")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("--out-dir", type=Path, required=True)
    b.add_argument("--check", type=int, default=25, help="items checked against the COG headers, per product")
    b.add_argument("--groups", type=int, help="only the first n 10 degree groups (tests)")
    p = sub.add_parser("publish")
    p.add_argument("--out-dir", type=Path, required=True)
    p.add_argument("--remote", required=True)
    a = ap.parse_args()
    if a.cmd == "build":
        build(a.out_dir, a.check, a.groups)
    else:
        publish(a.out_dir, a.remote)


if __name__ == "__main__":
    main()
