#!/usr/bin/env python3
"""
Render, validate and publish the Portolan catalog for geoBoundaries (gbOpen).

One STAC Collection per level (adm0 to adm5), each published in two layouts
from the same rows, as GAUL's are (gaul_catalog.py): the whole-world file as
the `data` asset, and one file per country under country=<iso3>/ through the
partition extension and one `data-<iso3>` asset each. Then one collection
per CGAZ level (cgaz_adm0 to cgaz_adm2), the world composite, one file each.
Counts, sizes and checksums come from the _manifest.json geoboundaries.py
writes; columns and extents from the Parquet footers. Each layer's PMTiles
archive is registered as GAUL's is (rel: pmtiles, a visual asset, styles).

Licences are per boundary, so the collections declare `other` and link the
release's licence summary (ATTRIBUTION.txt); every row carries its own.

The catalog sits beside the data, at /geoboundaries/catalog/catalog.json.

Usage:
  python3 scripts/datasets/geoboundaries_catalog.py build --out-dir out/geoboundaries/9.0 --dest build/catalog
  python3 scripts/datasets/geoboundaries_catalog.py check build/catalog
  python3 scripts/datasets/geoboundaries_catalog.py publish --out-dir out/geoboundaries/9.0 --remote parquetry:parquetry/geoboundaries
  uv run --project scripts --with matplotlib python scripts/datasets/geoboundaries_catalog.py thumbnails --out-dir out/geoboundaries/9.0
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import catalog as shared  # noqa: E402  scripts/catalog.py
import filedates  # noqa: E402
from catalog import (  # noqa: E402
    ALTERNATE_EXT, BUCKET, CONTACT_EMAIL, FILE_EXT, LOGO, PARQUET_TYPE, PARTITION_EXT,
    PORTOLAN_SCHEMA, PUBLIC_BASE, REPO, REPO_URL, S3_ENDPOINT, SITE_URL, TABLE_EXT,
    VERSION_EXT, md_link, multihash, now_rfc3339, write_json,
)
from datasets.gaul_catalog import connect, footer, shared_bg, shared_frame  # noqa: E402
from datasets.geoboundaries import CITATION, PARTITION_KEY, SITE  # noqa: E402
from datasets.pmtiles import PMTILES_TYPE  # noqa: E402

DATASET_PREFIX = "geoboundaries"
PUBLIC_DATA = f"{PUBLIC_BASE}/{DATASET_PREFIX}"
CATALOG_PREFIX = "catalog"
CATALOG_URL = f"{PUBLIC_DATA}/{CATALOG_PREFIX}"
CATALOG_ID = "geoboundaries-geoparquet"
THUMBS = REPO / "catalog" / "thumbnails" / "geoboundaries"
WEB_MAP_LINKS_EXT = "https://stac-extensions.github.io/web-map-links/v1.3.0/schema.json"
STYLE_TYPE = "application/vnd.mapbox.style+json"
ATTRIBUTION = "geoBoundaries (William & Mary geoLab), licences per boundary"
VIA_LINK = {"rel": "via", "href": SITE, "type": "text/html",
            "title": "geoBoundaries, where the boundaries are published"}
PAPER_LINK = {"rel": "cite-as", "href": "https://doi.org/10.1371/journal.pone.0231866",
              "type": "text/html", "title": "Runfola et al. (2020), PLoS ONE"}
PROVIDERS = [
    {"name": "geoBoundaries, William & Mary geoLab",
     "description": "Collects, standardises and publishes the boundaries, each under its "
                    "source's licence.",
     "url": SITE, "roles": ["producer", "licensor"]},
    {"name": "Geomermaids",
     "description": "Converted the GeoJSON to GeoParquet and PMTiles, attached each "
                    "boundary's metadata to its rows, and hosts this catalog and its data.",
     "url": SITE_URL, "email": CONTACT_EMAIL, "roles": ["processor", "host"]},
]

LEVEL_WORDS = {
    "ADM0": ("Countries (ADM0)", "one polygon per country"),
    "ADM1": ("First-level units (ADM1)", "states, provinces, regions"),
    "ADM2": ("Second-level units (ADM2)", "districts, departments, counties"),
    "ADM3": ("Third-level units (ADM3)", "subdistricts, municipalities"),
    "ADM4": ("Fourth-level units (ADM4)", "wards, villages, communes"),
    "ADM5": ("Fifth-level units (ADM5)", "the finest units a few countries publish"),
}

COLUMN_DOCS = {
    "shapeName": "Name of the unit, as the source writes it.",
    "shapeISO": "ISO 3166-2 code of the unit where the source gives one (often empty below ADM1).",
    "shapeID": "geoBoundaries identifier of the unit, unique within the release.",
    "shapeGroup": "ISO 3166-1 alpha-3 code of the country the boundary file belongs to; "
                  "the partition key.",
    "shapeType": "Level of the unit (ADM0 to ADM5); `Disputed` for CGAZ's disputed areas.",
    "boundaryID": "geoBoundaries identifier of the boundary file (country, level, build).",
    "boundaryCanonical": "The local name of the level, e.g. Department for France ADM2.",
    "boundaryYearRepresented": "The year (or years) the boundary represents.",
    "boundarySource": "Who drew the boundary: the agency or project geoBoundaries took it from.",
    "boundaryLicense": "The licence of this boundary. It applies to the row: check it before reuse.",
    "licenseSource": "Where the licence is stated.",
    "boundarySourceURL": "Where the source data is published.",
    "buildDate": "When geoBoundaries standardised the boundary (not the source's date).",
    "Continent": "Continent of the country, as geoBoundaries assigns it.",
    "bbox": "Per-row bounding box (xmin, ymin, xmax, ymax), declared as the GeoParquet "
            "covering. Filter on it to prune row groups before touching geometry.",
    "geometry": "Unit outline as native Parquet GEOMETRY (WKB), OGC:CRS84 lon/lat, MultiPolygon.",
}
for _k in range(5):
    COLUMN_DOCS[f"ADM{_k}_ID"] = f"shapeID of the ADM{_k} unit this one lies in, where the source file links it."
    COLUMN_DOCS[f"ADM{_k}_NAME"] = f"Name of the ADM{_k} unit this one lies in, where the source file links it."


def read_manifest(out_dir: Path | None) -> dict:
    if out_dir is not None:
        return json.loads((out_dir / "_manifest.json").read_text())
    import urllib.request
    latest = json.load(urllib.request.urlopen(f"{PUBLIC_DATA}/latest.json"))
    with urllib.request.urlopen(f"{PUBLIC_DATA}/{latest['version']}/_manifest.json") as r:
        return json.load(r)


def layer_title(name: str) -> tuple[str, str]:
    if name.startswith("CGAZ_"):
        level = name.split("_")[1]
        return (f"World composite, {LEVEL_WORDS[level][0]} (CGAZ)",
                f"geoBoundaries' Comprehensive Global Administrative Zones at {level}: every "
                f"country's {level} boundaries joined into one seamless, simplified world "
                f"layer, with one consistent treatment of disputed areas (shapeType "
                f"`Disputed`). Use it for world maps; use the {level.lower()} collection "
                f"for each country's full-resolution boundary and its metadata.")
    title, words = LEVEL_WORDS[name]
    return title, (f"Administrative units at {name} ({words}) for every country whose "
                   f"source goes that deep, as geoBoundaries publishes them, with the "
                   f"parent units each lies in and, on every row, its boundary's source, "
                   f"licence and year.")


def styles(version: str, tiles: dict, title: str) -> dict[str, dict]:
    source = {"data": {"type": "vector", "attribution": ATTRIBUTION,
                       "url": f"pmtiles://{PUBLIC_DATA}/{version}/{tiles['file']}"}}
    layer = tiles["layer"]
    outline = {"id": f"{layer}-outline", "type": "line", "source": "data", "source-layer": layer,
               "paint": {"line-color": "#3b4a5c",
                         "line-width": ["interpolate", ["linear"], ["zoom"], 2, 0.3, 10, 1.2]}}
    match = ["match", ["get", "Continent"],
             "Africa", "#d8a24a", "Asia", "#6f9a5b", "Europe", "#4f78a8",
             "Northern America", "#c95f4b", "Latin America and the Caribbean", "#b5553c",
             "Oceania", "#9a6aa8", "#bdbdbd"]
    return {
        "default.json": {"version": 8, "name": f"{title}, by continent", "sources": source,
                         "layers": [{"id": f"{layer}-fill", "type": "fill", "source": "data",
                                     "source-layer": layer,
                                     "paint": {"fill-color": match, "fill-opacity": 0.75}},
                                    outline]},
        "outlines.json": {"version": 8, "name": f"{title}, outlines only", "sources": source,
                          "layers": [outline]},
    }


def href(version: str, path: str) -> tuple[str, dict]:
    full = f"{DATASET_PREFIX}/{version}/{path}"
    return f"{PUBLIC_BASE}/{full}", {"s3": {"href": f"s3://{BUCKET}/{full}",
                                            "title": f"S3 endpoint {S3_ENDPOINT}, path style"}}


def build_collection(version: str, name: str, entry: dict, part: dict | None, tiles: dict,
                     columns, geo, updated: str, interval: list[str]) -> dict:
    title, description = layer_title(name)
    x0, y0, x1, y1 = geo["columns"]["geometry"]["bbox"]
    bbox = [max(-180.0, round(x0, 6)), max(-90.0, round(y0, 6)),
            min(180.0, round(x1, 6)), min(90.0, round(y1, 6))]
    undocumented = [c for c, _ in columns if c not in COLUMN_DOCS and not name.startswith("CGAZ_")]
    if undocumented:
        sys.exit(f"{name}: no column doc for {undocumented}")
    url, alt = href(version, f"{name}.parquet")
    turl, talt = href(version, tiles["file"])
    thumb = THUMBS / f"{name}.png"
    assets = {
        "data": {"href": url, "type": PARQUET_TYPE, "title": f"{title}, whole world in one file",
                 "description": f"{entry['features']:,} features in {entry['row_groups']} row group(s).",
                 "roles": ["data"], "file:size": entry["bytes"],
                 "file:checksum": "1220" + entry["sha256"], "alternate": alt},
    }
    for e in (part or {}).get("entries", []):
        purl, palt = href(version, f"{PARTITION_KEY}={e['country']}/{name}.parquet")
        assets[f"data-{e['country'].lower()}"] = {
            "href": purl, "type": PARQUET_TYPE, "title": f"{e['names'][0]} ({e['country']})",
            "description": f"{e['features']:,} features", "roles": ["data"],
            "file:size": e["bytes"], "file:checksum": "1220" + e["sha256"], "alternate": palt}
    assets |= {
        "pmtiles": {"href": turl, "type": PMTILES_TYPE, "title": f"{title}, vector tiles",
                    "description": f"PMTiles, layer `{tiles['layer']}`, zoom {tiles['min_zoom']} to "
                                   f"{tiles['max_zoom']}, {tiles['tiles']:,} tiles; properties: "
                                   f"{', '.join(tiles['properties'])}. Built with tylertoo {tiles['tylertoo']}.",
                    "roles": ["visual"], "file:size": tiles["bytes"],
                    "file:checksum": "1220" + tiles["sha256"], "alternate": talt},
        "style": {"href": "./styles/default.json", "type": STYLE_TYPE,
                  "title": "Units filled by continent, with outlines", "roles": ["style", "default"]},
        "style-outlines": {"href": "./styles/outlines.json", "type": STYLE_TYPE,
                           "title": "Outlines only, to lay over other data", "roles": ["style"]},
        "thumbnail": {"href": "./thumbnail.png", "type": "image/png",
                      "title": "World preview of the layer, flat styling", "roles": ["thumbnail"],
                      "file:size": thumb.stat().st_size, "file:checksum": multihash(thumb)},
    }
    col = {
        "type": "Collection", "stac_version": "1.1.0",
        "stac_extensions": [PORTOLAN_SCHEMA, TABLE_EXT, FILE_EXT, VERSION_EXT, ALTERNATE_EXT,
                            WEB_MAP_LINKS_EXT] + ([PARTITION_EXT] if part else []),
        "id": name.lower(), "title": title,
        "description": (
            f"{description} GeoParquet 2.0 with a bbox covering, {entry['features']:,} rows"
            + (f", published twice from the same rows: one whole-world file (the data asset) "
               f"and one file per country under {PARTITION_KEY}=<iso3>/ ({part['files']} files)"
               if part else "")
            + f", and a PMTiles archive (zoom {tiles['min_zoom']} to {tiles['max_zoom']}) for web "
              f"maps. geoBoundaries {version}. Licences are per boundary and given on every "
              f"row (boundaryLicense); most are CC BY, CC0 or public domain, some are "
              f"share-alike (ODbL, CC BY-SA). Boundaries under a permission granted to "
              f"geoBoundaries alone are left out."),
        "keywords": ["geoBoundaries", "administrative boundaries", "administrative units",
                     "GeoParquet", "global", name],
        "license": "other", "attribution": ATTRIBUTION, "version": version, "updated": updated,
        "providers": PROVIDERS,
        "extent": {"spatial": {"bbox": [bbox]}, "temporal": {"interval": [interval]}},
        "table:row_count": entry["features"], "table:primary_geometry": "geometry",
        "table:columns": [{"name": n, "type": t, "description": COLUMN_DOCS.get(n, "As in the CGAZ release.")}
                          for n, t in columns],
        "assets": assets,
        "links": [
            {"rel": "root", "href": "../catalog.json", "type": "application/json"},
            {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
            md_link("describedby", "./README.md", f"{title}: README"),
            md_link("agents", "./AGENTS.md", f"{title}: agent guide"),
            {"rel": "license", "href": f"{PUBLIC_DATA}/{version}/ATTRIBUTION.txt",
             "type": "text/plain", "title": "Licences, by boundary (ATTRIBUTION.txt)"},
            VIA_LINK, PAPER_LINK,
            {"rel": "alternate", "href": f"{PUBLIC_DATA}/{version}/", "type": "text/html",
             "title": f"Browse the {version} files"},
            {"rel": "pmtiles", "href": turl, "type": PMTILES_TYPE, "title": f"{title}, vector tiles",
             "pmtiles:layers": [tiles["layer"]]},
        ],
    }
    if part:
        col |= {"partition:scheme": "hive", "partition:strategy": "attribute",
                "partition:keys": [{"name": PARTITION_KEY, "type": "string",
                                    "description": "shapeGroup: ISO 3166-1 alpha-3 of the country. "
                                                   "One file per country that has this level."}],
                "partition:file_count": part["files"],
                "partition:glob": f"s3://{BUCKET}/{DATASET_PREFIX}/{version}/{PARTITION_KEY}=*/{name}.parquet"}
    return col


def access_md(version: str, name: str, part: bool) -> str:
    base = f"{PUBLIC_DATA}/{version}"
    one = (f"""One country, a small file:

```sql
INSTALL spatial; LOAD spatial;
SELECT shapeName, boundaryLicense FROM read_parquet('{base}/{PARTITION_KEY}=FRA/{name}.parquet');
```

""" if part else "")
    return one + f"""The whole world in one file, `{base}/{name}.parquet`, read in place: a
bbox filter reads only the row groups it needs.

```sql
SELECT shapeGroup, shapeName FROM read_parquet('{base}/{name}.parquet')
WHERE bbox.xmin <= 2.35 AND bbox.xmax >= 2.35 AND bbox.ymin <= 48.86 AND bbox.ymax >= 48.86;
```"""


LICENSE_MD = f"""\
Per boundary. Every row carries its boundary's licence (`boundaryLicense`,
`licenseSource`): most are CC BY, CC0, public domain or national open
licences; share-alike licences (ODbL, CC BY-SA) bind works derived from
those rows. Boundaries under a permission granted to geoBoundaries alone are
left out, here and in CGAZ. Cite geoBoundaries as:

> {CITATION}"""


def readme(col: dict, entry: dict, part: dict | None, tiles: dict, version: str) -> str:
    name = col["id"].upper() if not col["id"].startswith("cgaz") else "CGAZ_" + col["id"][5:].upper()
    schema = "\n".join(f"| `{c['name']}` | `{c['type']}` | {c['description']} |"
                       for c in col["table:columns"])
    return f"""\
# {col['title']}

{col['description']}

| | |
|---|---|
| Rows | {entry['features']:,} |
| Whole-world file | `{name}.parquet`, {entry['bytes'] / 1e6:,.0f} MB |
{f"| Per-country files | {part['files']} under `{PARTITION_KEY}=<iso3>/` |" + chr(10) if part else ""}| Map tiles | `{tiles['file']}`, {tiles['bytes'] / 1e6:,.0f} MB, zoom {tiles['min_zoom']} to {tiles['max_zoom']} |
| Release | geoBoundaries {version} |

## Access

{access_md(version, name, bool(part))}

## Schema

| Column | Type | Description |
|---|---|---|
{schema}

## License

{LICENSE_MD}
"""


def agents(col: dict, version: str, part: dict | None) -> str:
    name = col["id"].upper() if not col["id"].startswith("cgaz") else "CGAZ_" + col["id"][5:].upper()
    return f"""\
# {col['title']}: agent guide

One row per administrative unit, MultiPolygon, OGC:CRS84. geoBoundaries {version}.

## Access

{access_md(version, name, bool(part))}

## Query tips

- {"One country: the per-country file, keyed by shapeGroup (ISO3). " if part else ""}Filter on `bbox` before any geometry function.
- Parent units: `ADM<k>_ID` / `ADM<k>_NAME` link a unit to the levels above
  where the source provides them; join `ADM<k>_ID` to `shapeID` of the ADM<k>
  collection. Some deep levels carry no parent columns: use ST_Within instead.
- `shapeISO` is often empty below ADM1; `shapeID` is the stable key.
- Before reusing rows, read `boundaryLicense`: it varies by country and level,
  and share-alike licences bind derived works.
- For GAUL codes (FAO statistics), use the gaul catalog; this one adds levels
  below 2 and each boundary's national source.
"""


def build(out_dir: Path | None, dest: Path, *, updated: str | None = None) -> dict:
    manifest = read_manifest(out_dir)
    version = manifest["release"]["version"]
    entries = {e["name"]: e for e in manifest["files"] + manifest.get("cgaz", [])}
    parts = {p["name"]: p for p in manifest["partitions"]}
    tiles = {t["name"]: t for t in manifest["pmtiles"]}
    if set(entries) ^ set(tiles):
        sys.exit(f"layers without tiles: {sorted(set(entries) ^ set(tiles))}")
    missing = [n for n in entries if not (THUMBS / f"{n}.png").is_file()]
    if missing:
        sys.exit(f"missing thumbnails for {missing}: run the thumbnails command")
    updated = updated or now_rfc3339()
    year = manifest["release"]["published"][:4]
    interval = [f"{year}-01-01T00:00:00Z", manifest["release"]["published"][:19] + "Z"]
    con = connect(remote=out_dir is None)
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True)
    collections = []
    for name, entry in entries.items():
        src = str(out_dir / f"{name}.parquet") if out_dir else f"{PUBLIC_DATA}/{version}/{name}.parquet"
        columns, geo = footer(con, src)
        col = build_collection(version, name, entry, parts.get(name), tiles[name], columns, geo,
                               updated, interval)
        cdir = dest / col["id"]
        for fname, style in styles(version, tiles[name], col["title"]).items():
            write_json(cdir / "styles" / fname, style)
        for asset in col["assets"].values():
            if "style" in asset["roles"]:
                path = cdir / asset["href"]
                asset["file:size"], asset["file:checksum"] = path.stat().st_size, multihash(path)
        write_json(cdir / "collection.json", col)
        shutil.copyfile(THUMBS / f"{name}.png", cdir / "thumbnail.png")
        (cdir / "README.md").write_text(readme(col, entry, parts.get(name), tiles[name], version))
        (cdir / "AGENTS.md").write_text(agents(col, version, parts.get(name)))
        collections.append(col)

    description = (
        f"geoBoundaries {version} (gbOpen): administrative boundaries for every country, "
        f"mostly from national agencies, from countries (ADM0) down to ADM5 where the "
        f"source goes that deep, repacked from GeoJSON to GeoParquet 2.0 with a bbox "
        f"covering, one file per level and one per country and level, plus the CGAZ world "
        f"composite. Every row carries its boundary's source, year and licence. "
        f"{manifest['total_features']:,} units. Licences vary by boundary.")
    root = {
        "type": "Catalog", "stac_version": "1.1.0", "stac_extensions": [PORTOLAN_SCHEMA, VERSION_EXT],
        "id": CATALOG_ID, "title": f"geoBoundaries {version}", "description": description,
        "version": version, "updated": updated,
        "links": [
            {"rel": "self", "href": f"{CATALOG_URL}/catalog.json", "type": "application/json"},
            {"rel": "root", "href": "./catalog.json", "type": "application/json"},
            *({"rel": "child", "href": f"./{c['id']}/collection.json", "type": "application/json",
               "title": c["title"]} for c in collections),
            md_link("describedby", "./README.md", "Catalog README"),
            md_link("agents", "./AGENTS.md", "Catalog agent guide"),
            {"rel": "icon", "href": "./logo.png", "type": "image/png", "title": "Geomermaids"},
            {"rel": "license", "href": f"{PUBLIC_DATA}/{version}/ATTRIBUTION.txt",
             "type": "text/plain", "title": "Licences, by boundary (ATTRIBUTION.txt)"},
            VIA_LINK, PAPER_LINK,
            {"rel": "vcs", "href": REPO_URL, "type": "text/html", "title": "Converter and catalog source"},
            {"rel": "issues", "href": f"{REPO_URL}/issues", "type": "text/html", "title": "Report a problem"},
            {"rel": "alternate", "href": SITE_URL, "type": "text/html", "title": "Project site"},
        ],
    }
    write_json(dest / "catalog.json", root)
    shutil.copyfile(LOGO, dest / "logo.png")
    rows = "\n".join(f"| [{c['title']}](./{c['id']}/README.md) | {c['table:row_count']:,} |"
                     for c in collections)
    (dest / "README.md").write_text(f"""\
# {root['title']}

{description}

| Collection | Rows |
|---|---|
{rows}

Left out for their licence: {', '.join(manifest['left_out']) or 'none'}.

{filedates.DATES_MD}

## License

{LICENSE_MD}

## Maintainer

Geomermaids, {CONTACT_EMAIL}. Source and issues: {REPO_URL}.
""")
    listing = "\n".join(f"- `{c['id']}`: {c['title']}. {c['id']}/AGENTS.md" for c in collections)
    (dest / "AGENTS.md").write_text(f"""\
# {CATALOG_ID}: agent guide

geoBoundaries {version} as GeoParquet 2.0: one collection per level (ADM0 to ADM5),
each as one world file and one file per country under `{PARTITION_KEY}=<iso3>/`,
and the CGAZ world composite (ADM0 to ADM2). Files under `{PUBLIC_DATA}/{version}/`.

## Collections

{listing}

## Conventions

- Geometry is native Parquet GEOMETRY, OGC:CRS84 lon/lat, MultiPolygon, with a
  `bbox` covering: filter on it first.
- `shapeID` is the key; `ADM<k>_ID` points at the parent's `shapeID`.
- Licences vary by row (`boundaryLicense`); check before reuse.
- For FAO GAUL codes use the gaul catalog.

{filedates.DATES_MD}
""")
    filedates.apply(dest, filedates.load(PUBLIC_DATA, f"{PUBLIC_DATA}/{version}/_files/geoboundaries.json"))
    return manifest


def thumbnails(out_dir: Path, names: list[str] | None) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import shapely
    from matplotlib.collections import PolyCollection

    manifest = read_manifest(out_dir)
    names = names or [e["name"] for e in manifest["files"] + manifest.get("cgaz", [])]
    con = connect(remote=False)
    con.execute("INSTALL spatial; LOAD spatial;")
    THUMBS.mkdir(parents=True, exist_ok=True)
    for name in names:
        src = out_dir / (name + ".parquet")
        level = int(name[-1])
        if level <= 2:
            box = (-180.0, -60.0, 180.0, 84.0)
        else:
            # ADM3-5 cover a few dozen countries: frame them, not the world.
            box = con.execute(f"SELECT min(bbox.xmin), greatest(min(bbox.ymin), -60), max(bbox.xmax), "
                              f"least(max(bbox.ymax), 84) FROM read_parquet('{src}')").fetchone()
        x0, y0, x1, y1, aspect = shared_frame(*box)
        tol = (x1 - x0) / 1200
        rows = con.execute(f"SELECT ST_AsWKB(ST_SimplifyPreserveTopology(geometry, {tol})) "
                           f"FROM read_parquet('{src}')").fetchall()
        geoms = shapely.from_wkb([bytes(r[0]) for r in rows])
        rings = shapely.get_exterior_ring(shapely.get_parts(geoms))
        fig = plt.figure(figsize=(6, 4), dpi=100)
        ax = fig.add_axes((0, 0, 1, 1))
        ax.set_facecolor(shared_bg())
        fig.patch.set_facecolor(shared_bg())
        ax.add_collection(PolyCollection([shapely.get_coordinates(r) for r in rings],
                                         facecolors="#4f78a8" if name.startswith("CGAZ") else "#6f9a5b",
                                         # White edges on thousands of small units wash the fill out.
                                         edgecolors="#ffffff", linewidths=0.15 if level <= 1 else 0.0,
                                         alpha=0.85))
        ax.set_xlim(x0, x1)
        ax.set_ylim(y0, y1)
        ax.set_aspect(aspect)
        ax.axis("off")
        fig.savefig(THUMBS / f"{name}.png", dpi=100, facecolor=shared_bg())
        plt.close(fig)
        print(f"  {name:10} {len(geoms):>8,} features")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("--out-dir", type=Path)
    b.add_argument("--dest", type=Path, required=True)
    c = sub.add_parser("check")
    c.add_argument("tree", type=Path)
    u = sub.add_parser("publish")
    u.add_argument("--out-dir", type=Path)
    u.add_argument("--remote", required=True)
    u.add_argument("--dry-run", action="store_true")
    t = sub.add_parser("thumbnails")
    t.add_argument("--out-dir", type=Path, required=True)
    t.add_argument("--layers", nargs="*")
    args = p.parse_args()
    if args.cmd == "build":
        m = build(args.out_dir, args.dest)
        print(f"wrote {args.dest}/ ({m['total_features']:,} units)")
    elif args.cmd == "check":
        sys.exit(shared.check(args.tree, *shared.LOCAL_DATA))
    elif args.cmd == "publish":
        with tempfile.TemporaryDirectory(prefix="gb-catalog-") as tmp:
            tree = Path(tmp) / "catalog"
            build(args.out_dir, tree)
            if shared.check(tree, *shared.LOCAL_DATA):
                sys.exit("catalog failed rashid; not uploading")
            shared.upload(tree, args.remote, CATALOG_PREFIX, dry_run=args.dry_run)
    elif args.cmd == "thumbnails":
        thumbnails(args.out_dir, args.layers)


if __name__ == "__main__":
    main()
