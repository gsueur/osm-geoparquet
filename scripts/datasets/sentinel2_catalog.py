#!/usr/bin/env python3
"""
Render, validate and publish the Portolan catalog of the Sentinel-2 L2A scene
index (sentinel2_index.py): the index is the dataset, the images stay in
Element 84's bucket on AWS Open Data.

  sentinel-2/catalog/catalog.json                          root
  sentinel-2/catalog/sentinel-2-l2a-scenes/collection.json the index: one Parquet
                                                           file per year (`data-<year>`),
                                                           and the MGRS squares (`grid`,
                                                           `pmtiles`) with a style

No item per scene: the Parquet files are the listing (one row per scene, with
its MGRS square, time, cloud cover and box), read with DuckDB. Rows, sizes and
checksums come from the published index.json and grid/grid.json (the squares,
sentinel2_grid.py, left out until it is published); the extent from the files'
footer statistics (a few KB per year, no scan); `updated` is the newest change
the index holds (the latest `updated` of any scene), `checked` the build time.
The thumbnail (scenes per MGRS square in the last full year) is committed
under catalog/thumbnails/sentinel-2/. Spec: portolan-spec v0.3.0. Validator:
rashid, through scripts/catalog.py.

Usage:
  uv run --project scripts --with matplotlib \\
      python3 scripts/datasets/sentinel2_catalog.py thumbnails
  python3 scripts/datasets/sentinel2_catalog.py build --dest build/sentinel-2-catalog
  python3 scripts/datasets/sentinel2_catalog.py check build/sentinel-2-catalog
  python3 scripts/datasets/sentinel2_catalog.py publish --remote parquetry:parquetry/sentinel-2
"""

from __future__ import annotations

import argparse
import json
import math
import shutil
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from datasets.sentinel2_index import ATTRIBUTION, COLLECTION as SOURCE_COLLECTION
from datasets.gaul_catalog import STYLE_TYPE, WEB_MAP_LINKS_EXT
from datasets.pmtiles import PMTILES_TYPE, sha256 as pmtiles_sha256
from datasets.sentinel2_grid import GRID_URL, LAYER as GRID_LAYER, PROPERTY as GRID_PROPERTY
from datasets.sentinel2_index import PUBLIC as INDEX_URL

import catalog as shared  # scripts/catalog.py
from catalog import (
    ALTERNATE_EXT, BUCKET, CONTACT_EMAIL, FILE_EXT, LOGO, PARQUET_TYPE, PARTITION_EXT,
    PORTOLAN_SCHEMA, PUBLIC_BASE, REPO, REPO_URL, S3_ENDPOINT, SITE_URL, TABLE_EXT, md_link,
    multihash, write_json,
)

DATASET_PREFIX = "sentinel-2"
CATALOG_PREFIX = "catalog"
CATALOG_URL = f"{PUBLIC_BASE}/{DATASET_PREFIX}/{CATALOG_PREFIX}"
CATALOG_ID = "sentinel-2"
COLLECTION = "sentinel-2-l2a-scenes"
TITLE = "Sentinel-2 L2A: scene index (linked)"
THUMB = REPO / "catalog" / "thumbnails" / DATASET_PREFIX / f"{COLLECTION}.png"
STAC_API = "https://earth-search.aws.element84.com/v1"
SOURCE_BUCKET = "e84-earth-search-sentinel-data"
IMAGES = f"https://{SOURCE_BUCKET}.s3.us-west-2.amazonaws.com/{SOURCE_COLLECTION}"
GLOB = f"s3://{BUCKET}/{DATASET_PREFIX}/index/year=*/scenes.parquet"
# Earth Search links the notice at sentinel.esa.int, which no longer answers.
# The full STAC index of the same collection, maintained by Taylor Geospatial.
FULL_INDEX = "https://source.coop/tge-labs/s2-stac-geoparquet"
FULL_INDEX_MD = f"""\
This is a light list of scenes, one file per year, built for the Geobox
scene picker. For every item with all its STAC properties and assets, use
Taylor Geospatial's index of the same collection, as stac-geoparquet:
{FULL_INDEX}."""
LEGAL_NOTICE = "https://sentinels.copernicus.eu/documents/247904/690755/Sentinel_Data_Legal_Notice"

LICENSE_LINK = {"rel": "license", "href": LEGAL_NOTICE, "type": "application/pdf",
                "title": "Legal notice on the use of Copernicus Sentinel data: free, full and "
                         "open, with attribution"}
VIA_LINK = {"rel": "via", "href": "https://registry.opendata.aws/sentinel-2-l2a-cogs/",
            "type": "text/html",
            "title": "Sentinel-2 Level-2A COGs on the Registry of Open Data on AWS"}
CANONICAL_LINK = {"rel": "canonical", "href": f"{STAC_API}/collections/{SOURCE_COLLECTION}",
                  "type": "application/json",
                  "title": f"Element 84's Earth Search collection {SOURCE_COLLECTION}"}
PROVIDERS = [
    {"name": "European Space Agency (ESA), Copernicus programme",
     "roles": ["licensor", "producer"],
     "description": "Operates Sentinel-2 and produces the Level-2A surface reflectance.",
     "url": "https://sentinels.copernicus.eu/web/sentinel/missions/sentinel-2"},
    {"name": "Element 84", "roles": ["processor"],
     "description": f"Reprocessed Collection 1 to Cloud-Optimized GeoTIFFs, catalogues it in "
                    f"Earth Search and serves it from the bucket {SOURCE_BUCKET}.",
     "url": "https://element84.com/earth-search/"},
    {"name": "Geomermaids", "roles": ["processor"],
     "description": "Builds and hosts the scene index; hosts none of the images.",
     "url": SITE_URL, "email": CONTACT_EMAIL},
    {"name": "Amazon Web Services, Open Data", "roles": ["host"],
     "description": f"Hosts Element 84's bucket {SOURCE_BUCKET} (us-west-2), free to read.",
     "url": "https://registry.opendata.aws/sentinel-2-l2a-cogs/"},
]
COLUMN_DOCS = {
    "id": "The scene, S2C_T31TFL_20261121T103351_L2A.",
    "tile": "Its MGRS square, 31TFL or 09TWM (five characters, zone zero-padded).",
    "datetime": "When it was sensed (UTC).",
    "cloud_cover": "Percent of the scene under cloud (eo:cloud_cover).",
    "nodata_percent": "Percent of the square with no image: a square at the edge of a "
                      "satellite's pass is only partly imaged.",
    "snow_ice_percent": "Percent snow or ice, from the scene classification.",
    "vegetation_percent": "Percent vegetation, from the scene classification.",
    "water_percent": "Percent water, from the scene classification.",
    "platform": "sentinel-2a, sentinel-2b or sentinel-2c.",
    "processing_baseline": "ESA's processor version, 05.11.",
    "lat": "Latitude of the centre of the imaged part (proj:centroid), degrees.",
    "lon": "Longitude of the centre of the imaged part, degrees.",
    "west": "West edge of the box around the imaged part, degrees. Across the antimeridian "
            "(zones 1 and 60), west > east.",
    "south": "South edge of the box, degrees.",
    "east": "East edge of the box, degrees.",
    "north": "North edge of the box, degrees.",
    "created": "When Earth Search first held the scene (UTC).",
    "updated": "When Earth Search last changed it (UTC).",
}


def read_index(index_dir: Path | None) -> dict:
    """The run's index.json when given its folder (what it just uploaded: the edge
    may still serve the previous one for five minutes), else the published one."""
    if index_dir:
        return json.loads((index_dir / "index.json").read_text())
    with urllib.request.urlopen(f"{INDEX_URL}/index.json?t={time.time():.0f}", timeout=60) as r:
        return json.load(r)


def year_source(index: dict, year: str, index_dir: Path | None) -> str:
    """A year file to read footers from: the run's copy when it is the one
    index.json describes, else the published file at a URL carrying its sha256,
    which no cache holds an older copy of."""
    e = index["years"][year]
    if index_dir:
        local = index_dir / f"year={year}" / "scenes.parquet"
        if local.exists() and pmtiles_sha256(local) == e["sha256"]:
            return str(local)
    return f"{year_url(year)}?v={e['sha256'][:16]}"


def read_grid(path: Path | None = None) -> dict | None:
    """The published grid.json (or a local one), None while there is none."""
    if path:
        return json.loads(path.read_text())
    try:
        with urllib.request.urlopen(f"{GRID_URL}/grid.json?t={time.time():.0f}", timeout=60) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise


def style(grid: dict) -> dict:
    src = f"pmtiles://{GRID_URL}/{grid['files']['pmtiles']['file']}"
    return {
        "version": 8, "name": "Sentinel-2 MGRS squares",
        "sources": {"data": {"type": "vector", "url": src, "attribution": ATTRIBUTION}},
        "layers": [
            {"id": "squares-fill", "type": "fill", "source": "data", "source-layer": GRID_LAYER,
             "paint": {"fill-color": "#4f8fb0", "fill-opacity": 0.08}},
            {"id": "squares-outline", "type": "line", "source": "data", "source-layer": GRID_LAYER,
             "paint": {"line-color": "#2f6f8f",
                       "line-width": ["interpolate", ["linear"], ["zoom"], 2, 0.2, 9, 1.2]}},
        ],
    }


def grid_assets(grid: dict) -> tuple[dict, list[dict]]:
    """The squares' GeoParquet, PMTiles and style, and the web-map link."""
    pq, pm = grid["files"]["parquet"], grid["files"]["pmtiles"]
    paths = {k: f"{DATASET_PREFIX}/grid/{f['file']}" for k, f in grid["files"].items()}

    def s3(path: str) -> dict:
        return {"s3": {"href": f"s3://{BUCKET}/{path}", "title": f"S3 endpoint {S3_ENDPOINT}, path style"}}

    assets = {
        "grid": {"href": f"{PUBLIC_BASE}/{paths['parquet']}", "type": PARQUET_TYPE,
                 "title": "MGRS squares, GeoParquet", "roles": ["data"],
                 "description": f"{pq['rows']:,} squares, the ones the index holds: "
                                f"{GRID_PROPERTY}, epsg (the square's UTM zone) and its exact "
                                f"109.8 km outline (OGC:CRS84), split at the antimeridian.",
                 "file:size": pq["bytes"], "file:checksum": "1220" + pq["sha256"],
                 "table:primary_geometry": "geometry",
                 "table:columns": [
                     {"name": GRID_PROPERTY, "type": "VARCHAR",
                      "description": "The square, as `tile` in the index (31TFL)."},
                     {"name": "epsg", "type": "INTEGER",
                      "description": "The square's UTM zone, 326xx north or 327xx south: the "
                                     "CRS of its images."},
                     {"name": "geometry", "type": "GEOMETRY",
                      "description": "The square's outline, lon/lat (OGC:CRS84); a MultiPolygon "
                                     "when split at the antimeridian."}],
                 "alternate": s3(paths["parquet"])},
        "pmtiles": {"href": f"{PUBLIC_BASE}/{paths['pmtiles']}", "type": PMTILES_TYPE,
                    "title": "MGRS squares, vector tiles", "roles": ["visual"],
                    "description": f"PMTiles, layer `{pm['layer']}`, zoom {pm['zooms'][0]} to "
                                   f"{pm['zooms'][1]}, property `{GRID_PROPERTY}`.",
                    "file:size": pm["bytes"], "file:checksum": "1220" + pm["sha256"],
                    "alternate": s3(paths["pmtiles"])},
        "style": {"href": "./styles/default.json", "type": STYLE_TYPE,
                  "title": "MGRS squares", "roles": ["style", "default"]},
    }
    link = {"rel": "pmtiles", "href": f"{PUBLIC_BASE}/{paths['pmtiles']}", "type": PMTILES_TYPE,
            "title": "MGRS squares, vector tiles", "pmtiles:layers": [pm["layer"]]}
    return assets, [link]


def year_url(year: str) -> str:
    return f"{INDEX_URL}/year={year}/scenes.parquet"


def measured(index: dict, index_dir: Path | None = None) -> dict:
    """Extent and columns from the files' footers: no row is read."""
    urls = [year_source(index, y, index_dir) for y in sorted(index["years"])
            if index["years"][y]["rows"]]
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    stats = dict((r[0], r[1:]) for r in con.execute(
        f"SELECT path_in_schema, min(TRY_CAST(stats_min_value AS DOUBLE)), "
        f"max(TRY_CAST(stats_max_value AS DOUBLE)), min(stats_min_value) "
        f"FROM parquet_metadata({urls}) "
        f"WHERE path_in_schema IN ('west', 'south', 'east', 'north', 'datetime') "
        f"GROUP BY 1").fetchall())
    first = con.execute("SELECT strftime(CAST(? AS TIMESTAMPTZ) AT TIME ZONE 'UTC', "
                        "'%Y-%m-%dT%H:%M:%SZ')", [stats["datetime"][2]]).fetchone()[0]
    cols = [(r[0], r[1]) for r in con.execute(
        f"DESCRIBE SELECT * FROM read_parquet('{urls[-1]}', hive_partitioning = false)").fetchall()]
    # Longitude: the whole range. Scenes cover every longitude, and a footer's
    # min and max cannot tell a box across the antimeridian (west > east).
    # Latitude rounded outward, so the extent holds every box.
    bbox = [-180.0, math.floor(stats["south"][0] * 1e5) / 1e5, 180.0,
            math.ceil(stats["north"][1] * 1e5) / 1e5]
    return {"bbox": bbox, "first": first, "columns": cols}


def utc(ts: str) -> str:
    """index.json's times (2026-11-30T10:31:08.676Z) to whole seconds."""
    return ts[:19] + "Z"


def build_collection(index: dict, m: dict, grid: dict | None) -> dict:
    missing = [c for c, _ in m["columns"] if c not in COLUMN_DOCS]
    if missing:
        sys.exit(f"no column doc for {missing}")
    years = dict(sorted(index["years"].items()))
    assets = {}
    for y, e in years.items():
        path = f"{DATASET_PREFIX}/index/year={y}/scenes.parquet"
        assets[f"data-{y}"] = {
            "href": f"{PUBLIC_BASE}/{path}", "type": PARQUET_TYPE,
            "title": f"Scenes sensed in {y}", "roles": ["data"],
            "description": (f"{e['rows']:,} scenes, newest {utc(e['newest'])}." if e["rows"]
                            else "No scenes yet: the coming year's file, written ahead."),
            "file:size": e["bytes"], "file:checksum": "1220" + e["sha256"],
            "alternate": {"s3": {"href": f"s3://{BUCKET}/{path}",
                                 "title": f"S3 endpoint {S3_ENDPOINT}, path style"}}}
    stamps = [utc(e["updated"]) for e in years.values() if e.get("updated")]
    if not stamps:
        sys.exit("index.json gives no year an update time")
    updated = max(stamps)
    g_assets, g_links = grid_assets(grid) if grid else ({}, [])
    return {
        "type": "Collection", "stac_version": "1.1.0",
        "stac_extensions": [PORTOLAN_SCHEMA, PARTITION_EXT, TABLE_EXT, FILE_EXT, ALTERNATE_EXT,
                            *([WEB_MAP_LINKS_EXT] if grid else [])],
        "id": COLLECTION,
        "title": "Sentinel-2 L2A scenes (Collection 1, worldwide, since 2015)",
        "description": (
            f"A scene index of Sentinel-2 Level-2A (Collection 1): {index['scenes']:,} scenes "
            f"of Element 84's Earth Search collection {SOURCE_COLLECTION}, one Parquet row per "
            f"scene with its MGRS square, time, cloud cover, scene-classification shares, "
            f"centre and box, one file per year. Updated daily; the newest scene is "
            f"{utc(index['newest'])}. Metadata only: the images (a Cloud-Optimized GeoTIFF per "
            f"band, a true-colour TCI.tif and a preview) stay in the AWS Open Data bucket "
            f"{SOURCE_BUCKET}, at an address built from the row. A table without geometry: "
            f"filter on `tile` (rows are sorted by tile, then time) or on the box columns. "
            f"Earth Search's Collection 1 holds few scenes before 2018 and in 2022: the index "
            f"has what the API has, counted against it. "
            + (f"The {grid['squares']:,} MGRS squares it holds come as GeoParquet and PMTiles "
               f"(layer `{GRID_LAYER}`, property `{GRID_PROPERTY}`) for map pickers. "
               if grid else "")
            + f"Credit: {ATTRIBUTION}"),
        "keywords": ["Sentinel-2", "Level-2A", "L2A", "Copernicus", "satellite imagery",
                     "scene index", "MGRS", "Earth Search", "Parquet", "worldwide"],
        "license": "other",
        "attribution": ATTRIBUTION,
        "updated": updated,
        "checked": utc(index["built"]),
        "providers": PROVIDERS,
        "extent": {"spatial": {"bbox": [m["bbox"]]},
                   "temporal": {"interval": [[m["first"], None]]}},
        "partition:scheme": "hive",
        "partition:strategy": "attribute",
        "partition:keys": [{"name": "year", "type": "int64",
                            "description": "The year the scene was sensed (UTC). One file "
                                           "per year."}],
        "partition:file_count": len(years),
        "partition:glob": GLOB,
        "table:row_count": index["scenes"],
        "table:columns": [{"name": n, "type": t, "description": COLUMN_DOCS[n]}
                          for n, t in m["columns"]],
        "assets": {
            **assets,
            **g_assets,
            "thumbnail": {"href": "./thumbnail.png", "type": "image/png",
                          "title": "Scenes per MGRS square", "roles": ["thumbnail"],
                          "file:size": THUMB.stat().st_size, "file:checksum": multihash(THUMB)},
        },
        "links": [
            {"rel": "root", "href": "../catalog.json", "type": "application/json"},
            {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
            md_link("describedby", "./README.md", "Sentinel-2 L2A scenes: README"),
            md_link("agents", "./AGENTS.md", "Sentinel-2 L2A scenes: agent guide"),
            LICENSE_LINK, VIA_LINK, CANONICAL_LINK,
            {"rel": "related", "href": f"{INDEX_URL}/index.json", "type": "application/json",
             "title": "Build time, rows, sizes and checksums per year"},
            {"rel": "related", "href": FULL_INDEX, "type": "text/html",
             "title": "Taylor Geospatial's full STAC index of the same collection (stac-geoparquet)"},
            *g_links,
        ],
    }


def build_root(col: dict) -> dict:
    return {
        "type": "Catalog", "stac_version": "1.1.0", "stac_extensions": [PORTOLAN_SCHEMA],
        "id": CATALOG_ID, "title": TITLE,
        "description": (
            "Every Sentinel-2 Level-2A scene of Element 84's Earth Search (Collection 1) as a "
            "Parquet index: one row per scene with its MGRS square, time and cloud cover, one "
            f"file per year since 2015, updated daily. The images stay in the AWS Open Data "
            f"bucket {SOURCE_BUCKET}. Credit: {ATTRIBUTION}"),
        "updated": col["updated"], "checked": col["checked"],
        "links": [
            {"rel": "self", "href": f"{CATALOG_URL}/catalog.json", "type": "application/json"},
            {"rel": "root", "href": "./catalog.json", "type": "application/json"},
            {"rel": "child", "href": f"./{COLLECTION}/collection.json", "type": "application/json",
             "title": col["title"]},
            md_link("describedby", "./README.md", f"{TITLE}: README"),
            md_link("agents", "./AGENTS.md", f"{TITLE}: agent guide"),
            {"rel": "icon", "href": "./logo.png", "type": "image/png", "title": "Geomermaids"},
            LICENSE_LINK, VIA_LINK,
            {"rel": "vcs", "href": REPO_URL, "type": "text/html", "title": "Source code"},
            {"rel": "issues", "href": f"{REPO_URL}/issues", "type": "text/html",
             "title": "Report a problem"},
        ],
    }


# ---------- markdown ----------

EXAMPLE = (2.3488, 48.8534)   # Paris, square 31UDQ

LICENSE_MD = f"""\
Copernicus Sentinel data are free, full and open: use, copy, modify and
redistribute them, for any purpose, with attribution ({LEGAL_NOTICE}).
Credit for this index and what you derive from the images:

> {ATTRIBUTION}"""


def access_md(year: int) -> str:
    x, y = EXAMPLE
    return f"""\
The clearest scenes over a point in {year}:

```sql
INSTALL httpfs; LOAD httpfs;
SELECT id, tile, datetime, cloud_cover, nodata_percent
FROM read_parquet('{year_url(year)}')
WHERE west <= {x} AND east >= {x} AND south <= {y} AND north >= {y}
  AND cloud_cover < 10 AND nodata_percent < 5
ORDER BY datetime DESC;
```

One MGRS square over several years (rows are sorted by tile: a filter on
`tile` reads one or two row groups per file):

```sql
SELECT year(datetime) AS y, count(*) AS scenes, count(*) FILTER (cloud_cover < 10) AS clear
FROM read_parquet(['{year_url(year - 1)}',
                   '{year_url(year)}'])
WHERE tile = '31UDQ'
GROUP BY y ORDER BY y;
```

Every year at once, through the anonymous S3 endpoint (plain HTTPS cannot
expand a glob because it has no listing):

```sql
CREATE SECRET parquetry (TYPE s3, KEY_ID '', SECRET '', ENDPOINT '{S3_ENDPOINT}',
    URL_STYLE 'path', SCOPE 's3://{BUCKET}');
SELECT year, count(*) AS scenes
FROM read_parquet('{GLOB}', hive_partitioning = true)
WHERE tile = '31UDQ' GROUP BY year ORDER BY year;
```

A scene's images are in its folder, built from the row:

```
{IMAGES}/
  <zone, no leading zero>/<band letter>/<square>/<year>/<month, no leading zero>/<id>/
```

31TFL in November 2026 is `31/T/FL/2026/11/<id>/`: one COG per band
(`B04.tif` ... at 10, 20 or 60 m), `TCI.tif` (true colour, 10 m) and
`L2A_PVI.jpg` (a 343 px preview)."""


def newest_year(col: dict) -> int:
    """The newest year with scenes, for the examples."""
    return max(int(k[5:]) for k, a in col["assets"].items()
               if k.startswith("data-") and not a["description"].startswith("No scenes"))


def year_table(index: dict) -> str:
    rows = "\n".join(f"| {y} | {e['rows']:,} | {e['bytes'] / 1e6:,.1f} MB |"
                     for y, e in sorted(index["years"].items()) if e["rows"])
    return "| Year | Scenes | File |\n|---|---|---|\n" + rows


def grid_row(col: dict) -> str:
    if "pmtiles" not in col["assets"]:
        return ""
    g, t = col["assets"]["grid"], col["assets"]["pmtiles"]
    return (f"| MGRS squares | [`mgrs.parquet`]({g['href']}), {g['file:size'] / 1e6:,.1f} MB; "
            f"[`mgrs.pmtiles`]({t['href']}), layer `{GRID_LAYER}`, property `{GRID_PROPERTY}`, "
            f"{t['file:size'] / 1e6:,.1f} MB |\n")


def grid_md(col: dict) -> str:
    if "pmtiles" not in col["assets"]:
        return ""
    g, t = col["assets"]["grid"]["href"], col["assets"]["pmtiles"]["href"]
    return f"""
## MGRS squares

One polygon per square the index holds, computed from its id: 10,980 pixels
of 10 m in its UTM zone (`epsg`), 109.8 km on a side, overlapping its east
and south neighbours by 9.8 km; split at the antimeridian. `{g}` (GeoParquet,
`{GRID_PROPERTY}`, `epsg`, `geometry`) and `{t}` (layer `{GRID_LAYER}`,
property `{GRID_PROPERTY}`), rebuilt when a square appears in or leaves the
index. The squares under a point (often two to four: they overlap):

```sql
INSTALL spatial; LOAD spatial; INSTALL httpfs; LOAD httpfs;
SELECT {GRID_PROPERTY} FROM read_parquet('{g}')
WHERE ST_Contains(geometry, ST_Point({EXAMPLE[0]}, {EXAMPLE[1]}));
```
"""


def collection_readme(col: dict, index: dict) -> str:
    schema = "\n".join(f"| `{c['name']}` | `{c['type']}` | {c['description']} |"
                       for c in col["table:columns"])
    return f"""\
# {col['title']}

{col['description']}

| | |
|---|---|
| Index | `year=<YYYY>/scenes.parquet`, {col['partition:file_count']} files, {col['table:row_count']:,} rows |
| Source | {STAC_API}, collection `{SOURCE_COLLECTION}` |
| Images | {IMAGES}/ |
{grid_row(col)}
{year_table(index)}

{FULL_INDEX_MD}

## Access

{access_md(newest_year(col))}
{grid_md(col)}
## Columns

| Column | Type | Description |
|---|---|---|
{schema}

## Provenance

[sentinel2_index.py]({REPO_URL}/blob/main/scripts/datasets/sentinel2_index.py)
reads the Earth Search STAC API once a day for the scenes changed since the
last build and rewrites the years they fall in. Every rebuilt year is counted
against the API, and the build fails when the newest scene is more than 36
hours old. Nothing is downloaded or rehosted but the scenes' metadata.

## Dates

`updated` is the newest change the index holds (the latest `updated` of any
scene); `checked` the last build.

## License

{LICENSE_MD}
"""


def collection_agents(col: dict) -> str:
    return f"""\
# {col['title']}: agent guide

A table of scenes, not the images: find the scenes with SQL on the index,
then read their COGs with GDAL (`/vsicurl/`) or rasterio, a window at a time.

{FULL_INDEX_MD}

## Access

{access_md(newest_year(col))}

## Tips

- One file per year: read only the years you need, never all twelve for a
  recent question.
- Filter on `tile` when you know the MGRS square: rows are sorted by it. For
  a place, the box columns (`west`, `south`, `east`, `north`); a scene across
  the antimeridian (zones 1 and 60) has west > east.
- The box is that of the imaged part: a place inside the box of a half-imaged
  square (`nodata_percent` high) may be in the half without image.
- Neighbouring squares overlap by about 10 km: a point is often in two or
  four squares, each a separate scene of the same pass.
- Earth Search's Collection 1 has few scenes before 2018 and in 2022. Say so
  rather than read it as cloud or gaps in acquisition.
{grid_tip(col)}- Credit: {ATTRIBUTION}
"""


def grid_tip(col: dict) -> str:
    if "pmtiles" not in col["assets"]:
        return ""
    return (f"- The squares' outlines: {col['assets']['grid']['href']} (GeoParquet, "
            f"`{GRID_PROPERTY}` and `geometry`), the tiles {col['assets']['pmtiles']['href']} "
            f"(layer `{GRID_LAYER}`). For the square under a point, ST_Contains on it is exact; "
            f"the scene boxes are only boxes.\n")


def root_readme(root: dict, col: dict) -> str:
    return f"""\
# {root['title']}

{root['description']}

| Collection | Rows |
|---|---|
| [{col['title']}](./{COLLECTION}/README.md) | {col['table:row_count']:,} |

## License

{LICENSE_MD}

## Maintainer

Geomermaids, {CONTACT_EMAIL}. Source and issues: {REPO_URL}.
"""


def root_agents(col: dict) -> str:
    return f"""\
# {CATALOG_ID}: agent guide

The Sentinel-2 L2A scene index. One collection: `{COLLECTION}`
({COLLECTION}/AGENTS.md). Index: {INDEX_URL}/year=<YYYY>/scenes.parquet.
Images: {IMAGES}/. Credit: {ATTRIBUTION}
"""


# ---------- build ----------

def build(dest: Path, index_dir: Path | None = None, grid_json: Path | None = None) -> dict:
    if not THUMB.is_file():
        sys.exit(f"missing {THUMB}: run the thumbnails command")
    if dest.exists():
        shutil.rmtree(dest)
    cdir = dest / COLLECTION
    index = read_index(index_dir)
    grid = read_grid(grid_json)
    col = build_collection(index, measured(index, index_dir), grid)
    if grid:
        write_json(cdir / "styles" / "default.json", style(grid))
        asset = col["assets"]["style"]
        asset["file:size"] = (cdir / asset["href"]).stat().st_size
        asset["file:checksum"] = multihash(cdir / asset["href"])
    write_json(cdir / "collection.json", col)
    shutil.copyfile(THUMB, cdir / "thumbnail.png")
    (cdir / "README.md").write_text(collection_readme(col, index))
    (cdir / "AGENTS.md").write_text(collection_agents(col))
    root = build_root(col)
    write_json(dest / "catalog.json", root)
    shutil.copyfile(LOGO, dest / "logo.png")
    (dest / "README.md").write_text(root_readme(root, col))
    (dest / "AGENTS.md").write_text(root_agents(col))
    return col


def check(tree: Path) -> int:
    # The year files are checked by their checksums in index.json; the images
    # are not ours: no byte pass.
    return shared.check(tree, *shared.LOCAL_DATA, ignore=shared.LOCAL_GLOB_FINDINGS)


def publish(remote: str, *, dry_run: bool, index_dir: Path | None = None) -> None:
    with tempfile.TemporaryDirectory(prefix="sentinel-2-catalog-") as tmp:
        tree = Path(tmp) / "catalog"
        build(tree, index_dir)
        if check(tree):
            sys.exit("catalog failed rashid; not uploading")
        shared.upload(tree, remote, CATALOG_PREFIX, dry_run=dry_run)


# ---------- thumbnail ----------

def thumbnails() -> None:
    """Scenes per MGRS square in the last full year: each square's box, filled by count."""
    import datetime as dt

    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.collections import PatchCollection
    from matplotlib.colors import LinearSegmentedColormap, Normalize
    from matplotlib.patches import Rectangle

    from thumbnails import BACKGROUND

    year = dt.date.today().year - 1
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    # Every scene counts; the square's box is the widest box of its scenes
    # that do not cross the antimeridian (west > east), and a square with only
    # such scenes (a few in zones 1 and 60) is not drawn.
    rows = con.execute(f"SELECT min(west) FILTER (east >= west), min(south), "
                       f"max(east) FILTER (east >= west), max(north), count(*) "
                       f"FROM read_parquet('{year_url(year)}') GROUP BY tile "
                       f"HAVING count(*) FILTER (east >= west) > 0 ORDER BY 5").fetchall()
    top = sorted(r[4] for r in rows)[int(len(rows) * 0.98)]
    cmap = LinearSegmentedColormap.from_list("scenes", ["#d6e8f0", "#4f8fb0", "#123f5a"])
    fig = plt.figure(figsize=(6, 4), dpi=100)
    ax = fig.add_axes((0, 0, 1, 1))
    fig.patch.set_facecolor(BACKGROUND)
    ax.set_facecolor(BACKGROUND)
    pc = PatchCollection([Rectangle((w, s), e - w, n - s) for w, s, e, n, _ in rows],
                         cmap=cmap, norm=Normalize(0, top), edgecolor="none")
    pc.set_array([min(r[4], top) for r in rows])
    ax.add_collection(pc)
    ax.set_xlim(-180, 180)
    ax.set_ylim(-60, 84)    # little but Antarctica's coast south of 60 S
    ax.set_aspect("auto")   # plate carree stretched to 3:2
    ax.axis("off")
    THUMB.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(THUMB, dpi=100, facecolor=BACKGROUND)
    plt.close(fig)
    print(f"  {len(rows):,} squares of {year} -> {THUMB.relative_to(REPO)}")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("--dest", type=Path, required=True)
    b.add_argument("--index-dir", type=Path, help="the run's index folder (index.json, year files)")
    b.add_argument("--grid-json", type=Path, help="a local grid.json instead of the published one")
    c = sub.add_parser("check")
    c.add_argument("tree", type=Path)
    u = sub.add_parser("publish")
    u.add_argument("--remote", required=True)
    u.add_argument("--dry-run", action="store_true")
    u.add_argument("--index-dir", type=Path, help="the run's index folder (index.json, year files)")
    sub.add_parser("thumbnails")
    a = p.parse_args()
    if a.cmd == "build":
        build(a.dest, a.index_dir, a.grid_json)
        print(f"wrote {a.dest}/")
    elif a.cmd == "check":
        sys.exit(check(a.tree))
    elif a.cmd == "publish":
        publish(a.remote, dry_run=a.dry_run, index_dir=a.index_dir)
    else:
        thumbnails()


if __name__ == "__main__":
    main()
