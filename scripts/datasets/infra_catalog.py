#!/usr/bin/env python3
"""
Render, validate and publish the Portolan catalog for GMWID, the GeoMermaids
World Infrastructures Dataset (OpenStreetMap infrastructure, enriched).

One STAC Collection per layer of infra.py (27), in four groups, each with its
layer's one whole-world file as the data asset, and its PMTiles archive
(infra.py tiles, the manifest's `pmtiles`) registered as formats.md asks: a
`rel: pmtiles` link with `pmtiles:layers` (web-map-links v1.3.0), the same
file as a `visual` asset, and a MapLibre style under styles/ as the
`default` style asset. Row counts come from
_manifest.json, sizes from the files, extents from the bbox column and column
types from the footer, all read from the build's output directory. Only
latest/ is published, and the next build replaces it, so assets carry sizes
but no checksums (spec: a publisher that cannot keep one current should omit
it).

The catalog is published beside the data, at /gmwid/catalog/,
so the dataset stays one self-contained prefix. Spec, validator (rashid),
STAC constants and uploader are shared with the OSM catalog (scripts/catalog.py).

Usage:
  python3 scripts/datasets/infra_catalog.py build --out-dir out/latest --dest build/infra-catalog
  python3 scripts/datasets/infra_catalog.py check build/infra-catalog
  python3 scripts/datasets/infra_catalog.py publish --out-dir out/latest \\
      --remote parquetry:parquetry/gmwid
  # the committed thumbnails, re-rendered only when the data changes a lot
  uv run --project scripts --with matplotlib python scripts/datasets/infra_catalog.py \\
      thumbnails --out-dir out/latest
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import sys
import tempfile
import urllib.request
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from datasets import infra
from datasets.gaul_catalog import STYLE_TYPE, WEB_MAP_LINKS_EXT
from datasets.pmtiles import PMTILES_TYPE

import catalog as shared  # scripts/catalog.py
import filedates  # noqa: E402  scripts/filedates.py
from catalog import (
    ALTERNATE_EXT,
    BUCKET,
    CONTACT_EMAIL,
    FILE_EXT,
    LICENSE,
    LICENSE_LINK,
    LOGO,
    OSM_ATTRIBUTION,
    PARQUET_TYPE,
    PORTOLAN_SCHEMA,
    PUBLIC_BASE,
    REPO,
    REPO_URL,
    S3_ENDPOINT,
    SITE_URL,
    TABLE_EXT,
    VERSION_EXT,
    VIA_LINK,
    md_link,
    multihash,
    now_rfc3339,
    write_json,
)

DATASET_PREFIX = "gmwid"
PUBLIC_DATA = f"{PUBLIC_BASE}/{DATASET_PREFIX}"
# The workflow stamps what it uploads (scripts/filedates.py): `updated` is
# when the data last changed, `checked` the last build.
STAMPS = [f"{PUBLIC_DATA}/_files/gmwid.json", f"{PUBLIC_DATA}/_files/gmwid-nsta.json"]
DATA_URL = f"{PUBLIC_DATA}/latest"
PAGE_URL = "https://gmwid.geomermaids.com"
CATALOG_PREFIX = "catalog"
CATALOG_URL = f"{PUBLIC_DATA}/{CATALOG_PREFIX}"
CATALOG_ID = "gmwid"
THUMBS = REPO / "catalog" / "thumbnails" / "gmwid"
# One hand-made MapLibre style per layer, and the fonts their labels ask for
# (Noto Sans Regular).
STYLES = REPO / "catalog" / "styles" / "gmwid"
GLYPHS = "https://tiles.openfreemap.org/fonts/{fontstack}/{range}.pbf"
OIM_URL = "https://openinframap.org"

PROVIDERS = [
    {
        "name": "OpenStreetMap contributors",
        "description": "Created and maintain the data, published under the ODbL 1.0.",
        "url": "https://www.openstreetmap.org/",
        "roles": ["producer", "licensor"],
    },
    {
        "name": "Geofabrik GmbH",
        "description": "Publishes the continental OSM extracts this catalog is built from.",
        "url": "https://download.geofabrik.de/",
        "roles": ["processor"],
    },
    {
        "name": "U.S. Energy Information Administration (EIA)",
        "description": "Publishes EIA-860M, the monthly inventory of US generators; the "
                       "operating plants OpenStreetMap lacks are added from it (public "
                       "domain).",
        "url": "https://www.eia.gov/electricity/data/eia860m/",
        "roles": ["producer"],
    },
    {
        "name": "U.S. Geological Survey and Lawrence Berkeley National Laboratory",
        "description": "Publish the US Large-Scale Solar Photovoltaic Database (USPVDB), "
                       "whose outlines replace EIA's points for the solar plants added "
                       "(public domain).",
        "url": "https://energy.usgs.gov/uspvdb/",
        "roles": ["producer"],
    },
    {
        "name": "U.S. Geological Survey, American Clean Power Association and Lawrence "
                "Berkeley National Laboratory",
        "description": "Publish the United States Wind Turbine Database (USWTDB); the "
                       "turbines OpenStreetMap lacks are added from it (public domain).",
        "url": "https://energy.usgs.gov/uswtdb/",
        "roles": ["producer"],
    },
    {
        "name": "Federal Communications Commission (FCC)",
        "description": "Publishes the Antenna Structure Registration; the constructed "
                       "communication towers OpenStreetMap lacks are added from it (public "
                       "domain).",
        "url": "https://www.fcc.gov/uls/transactions/daily-weekly",
        "roles": ["producer"],
    },
    {
        "name": "Bureau of Safety and Environmental Enforcement and Bureau of Ocean Energy "
                "Management",
        "description": "Publish the US Outer Continental Shelf's boreholes, platform "
                       "structures and pipeline segments; those OpenStreetMap lacks are "
                       "added from them (public domain).",
        "url": "https://www.data.bsee.gov/",
        "roles": ["producer"],
    },
    {
        "name": "Agence ORE",
        "description": "Publishes the HTA/BT substations of every French distribution "
                       "operator; those OpenStreetMap lacks are added from it (Licence "
                       "Ouverte 2.0).",
        "url": "https://opendata.agenceore.fr/",
        "roles": ["producer"],
    },
    {
        "name": "Environmental Defense Fund and MethaneSAT, LLC",
        "description": "Publish the Oil and Gas Infrastructure Mapping (OGIM) database "
                       "v3.0; the wells, sites, platforms and pipelines OpenStreetMap lacks "
                       "are added, except from the sources in it whose terms restrict reuse "
                       "(CC BY 4.0).",
        "url": "https://doi.org/10.5281/zenodo.22835235",
        "roles": ["producer"],
    },
    {
        "name": "Geomermaids",
        "description": "Extracts the infrastructure, derives the typed columns following "
                       "Open Infrastructure Map's data model, and maintains and hosts "
                       "this catalog and its data.",
        "url": SITE_URL,
        "email": CONTACT_EMAIL,
        "roles": ["processor", "host"],
    },
]

# The credit a map must show for each layer: OSM, plus the added sources whose
# licence requires attribution. Agence ORE: Licence Ouverte 2.0; OGIM: CC BY
# 4.0. EIA, USPVDB, USWTDB, FCC and BSEE/BOEM are US federal works, public
# domain, and NSTA's rows are not in these layers (infra.py).
EXTRA_CREDITS = {"power_substation": ["Agence ORE"],
                 **{name: ["OGIM (EDF, MethaneSAT)"] for name in infra.OGIM_LAYERS}}


def attribution(name: str) -> str:
    return ", ".join([OSM_ATTRIBUTION, *EXTRA_CREDITS.get(name, [])])


# Title, description. Order and names are infra.LAYERS'.
LAYER_DOCS = {
    "power_line": ("Power lines and cables",
                   "Overhead lines, minor lines and underground or submarine cables "
                   "(power=line, minor_line, cable), with voltages in kV per circuit."),
    "power_circuit": ("Power circuits",
                      "Circuits assembled from route=power relations: the voltage, "
                      "length and substations of each circuit, across the line sections "
                      "that carry it."),
    "power_tower": ("Power towers and poles",
                    "The supports of power lines (power=tower, pole, portal), with "
                    "their design and height, and the transformer tags of pole-mounted "
                    "transformers."),
    "power_substation": ("Substations",
                         "Substations, with their voltages in kV. Site relations are "
                         "merged into one feature, and the circuits ending there are listed. "
                         "In France, completed with the HTA/BT substations Agence ORE "
                         "publishes and OpenStreetMap lacks (origin = 'ore')."),
    "power_plant": ("Power plants",
                    "Power plants, with source, method and output in MW, tagged or "
                    "estimated from their generators (and, for solar farms, their area). "
                    "In the US, completed with the operating plants EIA-860M reports and "
                    "OpenStreetMap lacks (origin = 'eia')."),
    "power_generator": ("Generators",
                        "Individual generators (wind turbines, solar panels, hydro units), "
                        "with source, method and output in MW, tagged or estimated. In the "
                        "US, completed with the wind turbines USWTDB lists and "
                        "OpenStreetMap lacks (origin = 'uswtdb')."),
    "power_switchgear": ("Switchgear and transformers",
                         "Switches, transformers, compensators, insulators, terminals "
                         "and converters, with their voltages."),
    "power_other": ("Other power features",
                    "Every other power=* value, kept so nothing tagged power is lost "
                    "(Open Infrastructure Map does not draw these)."),
    "telecom_cable": ("Telecom cables",
                      "Telecommunication lines and cables, submarine cables included."),
    "telecom_building": ("Telecom buildings",
                         "Data centres, telephone exchanges and telecommunication offices."),
    "telecom_location": ("Telecom locations",
                         "Other telecom=* points and areas (connection points, "
                         "distribution points)."),
    "telecom_mast": ("Masts and communication towers",
                     "Masts and towers carrying antennas, with their height and the "
                     "services they host (mobile, television, radio...). In the US, "
                     "completed with the constructed towers of the FCC's Antenna Structure "
                     "Registration OpenStreetMap lacks (origin = 'fcc')."),
    "telecom_antenna": ("Antennas", "Antennas mapped on their own (man_made=antenna)."),
    "utility_pole": ("Utility poles", "Poles for other utilities (man_made=utility_pole)."),
    "street_cabinet": ("Street cabinets",
                       "Street cabinets, by the utility they serve (telecom, power, "
                       "water...)."),
    "pipeline": ("Pipelines",
                 "Pipelines, with the substance they carry, a category (oil, gas, "
                 "water...) and their length. Completed with the pipelines BOEM (US "
                 "offshore) and OGIM (worldwide) report and OpenStreetMap lacks."),
    "petroleum_site": ("Oil and gas sites",
                       "Refineries, terminals, storage, well clusters and other oil and "
                       "gas industrial sites. Completed from OGIM with the refineries, "
                       "processing plants, LNG terminals and stations OpenStreetMap lacks."),
    "petroleum_well": ("Oil and gas wells",
                       "Petroleum and oil wells. Completed with the drilled, unplugged "
                       "wells BSEE (US offshore) and OGIM (worldwide) report and "
                       "OpenStreetMap lacks."),
    "offshore_platform": ("Offshore platforms",
                          "Offshore platforms (man_made=offshore_platform). Completed with "
                          "the platforms BSEE (US offshore) and OGIM report and OpenStreetMap "
                          "lacks."),
    "pipeline_feature": ("Pipeline features",
                         "Valves, compressors, pig launchers and other features on "
                         "pipelines."),
    "marker": ("Markers", "Markers of buried utilities (marker=*)."),
    "water_treatment_plant": ("Water treatment plants",
                              "Water works and desalination plants."),
    "wastewater_plant": ("Wastewater plants", "Wastewater treatment plants."),
    "pumping_station": ("Pumping stations", "Pumping stations, by the substance pumped."),
    "water_tower": ("Water towers", "Water towers, with their height."),
    "water_well": ("Water wells", "Water wells, with the pump type and whether the water is drinkable."),
    "pressurised_waterway": ("Pressurised waterways",
                             "Penstocks and other pressurised waterways feeding hydro plants."),
}

# The root lists these four; each lists its layers (27 flat children are hard
# to browse, PTL-CAT-001). Keys are infra.Layer.group.
GROUPS = {
    "power": ("Power", "Lines, circuits, towers, substations, plants, generators and "
                       "switchgear."),
    "telecoms": ("Telecoms", "Cables, data centres and exchanges, masts, antennas, poles "
                             "and street cabinets."),
    "petroleum": ("Oil and gas", "Pipelines, oil and gas sites, wells, offshore platforms, "
                                 "pipeline features and markers."),
    "water": ("Water", "Water and wastewater treatment plants, pumping stations, water "
                       "towers, wells and pressurised waterways."),
}

COMMON_DOCS = {
    "osm_id": "OSM element id. With osm_type, the key back to openstreetmap.org.",
    "osm_type": "OSM element type: node, way or relation. NULL on rows from another "
                "source (origin).",
    "origin": "Where the row comes from: osm, or the authoritative source that reports "
              "a feature OpenStreetMap does not have (no osm_id and no tags; see "
              "_coverage.json): eia (US power plants, EIA-860M; solar farms with their "
              "USPVDB outline), uswtdb (US wind turbines), fcc (US communication towers, "
              "FCC Antenna Structure Registration), ore (French HTA/BT substations, Agence "
              "ORE), boem (US offshore wells, platforms and pipelines, BSEE and BOEM), ogim "
              "(oil and gas worldwide, OGIM v3.0). NSTA's UK wells, platforms and pipelines "
              "OSM lacks are not in these files: their licence is non-commercial, so they "
              "are published apart, with the same schema and origin nsta, in nsta/.",
    "source_id": "On a row from another source, its ID there: EIA plant ID, USWTDB "
                 "case_id, FCC registration number, API well number or BSEE "
                 "complex/structure or BOEM segment number, OGIM_ID. NULL on OSM rows and "
                 "on ORE's, which publishes no code.",
    "country": "ISO 3166-1 alpha-2 code of the country the feature is in (FAO GAUL "
               "codes for disputed areas), or _intl on the high seas. Rows are "
               "Hilbert-sorted, so a filter on it skips most row groups.",
    "state": "Slug of the FAO GAUL 2024 first-level unit the feature is in "
             "(texas, bayern), _offshore in a country's EEZ, _intl on the high seas. "
             "Filter with country: the same slug can exist in two countries.",
    "type": "The feature's kind within the layer: the value of the layer's main tag "
            "(line, minor_line, cable for power_line), whatever its lifecycle.",
    "lifecycle": "active, construction, proposed or disused, read from the lifecycle "
                 "prefixes and values of the layer's main tag. Abandoned features are not "
                 "in this file: they are in abandoned/, the same layers and schema.",
    "name": "The name tag; where there is none, the first of its lifecycle form "
            "(disused:name...), official_name, name:en, short_name, alt_name, "
            "loc_name, seamark:name, substation:name, site_name, or the only "
            "name:<lang>. The tags keep every original.",
    "names": "Every name and name:<lang> tag, keyed by tag.",
    "operator": "The operator tag.",
    "operator_wikidata": "The operator:wikidata tag.",
    "ref": "The ref tag.",
    "wikidata": "The wikidata tag.",
    "wikipedia": "The wikipedia tag.",
    "start_date": "The start_date tag, as tagged.",
    "website": "The website tag.",
    "tags": "Every OSM tag of the element. Anything not promoted to a column is a "
            "tags['key'] lookup away. NULL on rows from another source.",
    "bbox": "Per-row bounding box (xmin, ymin, xmax, ymax, float32 rounded outward), "
            "declared as the GeoParquet covering. Filter on it to prune row groups.",
    "geometry": "Native Parquet GEOMETRY (WKB), OGC:CRS84 lon/lat. Closed ways are "
                "lines or polygons as the layer's features are, never both.",
}

DERIVED_DOCS = {
    "voltages_kv": "Voltages in kV, one entry per circuit, highest first; a single "
                   "voltage on a multi-circuit line is repeated for each circuit "
                   "(Open Infrastructure Map's rule). Non-integer entries are dropped.",
    "voltage_kv": "The highest voltage, in kV.",
    "voltage_primary_kv": "Highest voltage:primary, in kV.",
    "voltage_secondary_kv": "Highest voltage:secondary, in kV.",
    "voltage_tertiary_kv": "Highest voltage:tertiary, in kV.",
    "circuits": "The circuits tag as an integer.",
    "cables": "The cables tag as an integer.",
    "frequency_hz": "The first value of the frequency tag, in Hz.",
    "length_km": "Geodesic length, in km.",
    "area_m2": "Geodesic area, in m². NULL for points and lines.",
    "height_m": "The height tag as a number, in metres.",
    "transition": "True where location:transition=yes: the line goes underground here.",
    "source": "The first value of generator:source or plant:source.",
    "output_mw": "The tagged electrical output, converted to MW (W, kW, MW and GW "
                 "units; a value without a unit is NULL).",
    "output_mw_estimated": "The output in MW: tagged if it is, else estimated as Open "
                           "Infrastructure Map does (solar: modules x 250 W, else 150 W/m² "
                           "of panel, else 4 kW per point; a plant also sums its generators, "
                           "or 40 W/m² for a solar farm's area).",
    "output_basis": "Where output_mw_estimated comes from: tagged, generators, modules, "
                    "area or point.",
    "generator_count": "Number of generators inside the plant or its site relation.",
    "generator_output_mw": "Summed output of those generators, in MW.",
    "section_count": "Number of line sections the circuit relation holds.",
    "substation_members": "The substations the circuit relation lists, as (osm_type, osm_id).",
    "circuit_ids": "OSM ids of the circuit relations ending at the substation.",
    "services": "What the mast hosts, from its communication:* tags (mobile_phone, "
                "television...), sorted.",
    "utility": "The first value of the utility tag.",
    "eia_plant_id": "The plant's EIA plant ID: from ref:US:EIA on OSM plants, EIA's own "
                    "on the rows it adds. The key to join EIA's generator, capacity and "
                    "generation data.",
    "field_name": "The field_name tag: the oil or gas field, not the feature's own name.",
    "category": "Pipeline category from the substance (oil, gas, water, "
                "heat, ...), Open Infrastructure Map's grouping.",
}

_TAG = re.compile(r"(?:first_semi\()?tags\['([^']+)'\]\)?")


def column_docs() -> dict[str, str]:
    """Every column of every layer described: common, derived, and plain tag
    copies from their infra.py expression."""
    docs = dict(COMMON_DOCS)
    for layer in infra.LAYERS:
        for name, expr in layer.columns:
            if name in DERIVED_DOCS:
                docs.setdefault(name, DERIVED_DOCS[name])
                continue
            m = _TAG.fullmatch(expr)
            if not m:
                sys.exit(f"{layer.name}.{name}: derived column with no doc ({expr})")
            docs.setdefault(name, f"The {m.group(1)} tag." if not expr.startswith("first_semi")
                            else f"The first value of the {m.group(1)} tag.")
    return docs


# ---------- measured inputs ----------

def read_as_of(attribution: str | None) -> list[str]:
    """The Geofabrik timestamps ATTRIBUTION.txt lists, as a STAC interval."""
    if attribution and Path(attribution).is_file():
        text = Path(attribution).read_text()
    else:
        with urllib.request.urlopen(attribution or f"{PUBLIC_DATA}/ATTRIBUTION.txt") as r:
            text = r.read().decode()
    stamps = sorted(re.findall(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", text))
    if not stamps:
        sys.exit("no source timestamp in ATTRIBUTION.txt")
    return [stamps[0], stamps[-1]]


def remote_sizes(remote: str) -> dict[str, int]:
    """Published sizes (<layer>.parquet -> bytes), for a catalog rendered
    from another build of the same input: the rows are the same, the bytes
    are not (parquet encoding is not reproducible)."""
    import subprocess
    out = subprocess.run(["rclone", "lsjson", "--files-only", f"{remote}/latest/"],
                         check=True, capture_output=True, text=True).stdout
    return {e["Path"]: e["Size"] for e in json.loads(out)
            if e["Path"].endswith((".parquet", ".pmtiles"))}


def data_asset(name: str, agg: dict) -> dict:
    path = f"{DATASET_PREFIX}/latest/{name}.parquet"
    return {
        "href": f"{PUBLIC_BASE}/{path}",
        "type": PARQUET_TYPE,
        "title": "The whole world",
        "description": f"{agg['rows']:,} features in {agg['row_groups']:,} row groups of "
                       f"32,000, Hilbert-sorted: a bbox filter reads only the groups it "
                       f"touches, and one on country and state skips most of the others.",
        "roles": ["data"],
        "file:size": agg["bytes"],
        "alternate": {"s3": {"href": f"s3://{BUCKET}/{path}",
                             "title": f"S3 endpoint {S3_ENDPOINT}, path style"}},
    }


def measure(out_dir: Path, sizes: dict[str, int] | None = None) -> dict[str, dict]:
    """Per layer: rows, size, row groups, extent, columns, countries, and
    its archive's manifest entry (tiles) when the build tiled it."""
    manifest = json.loads((out_dir / "_manifest.json").read_text())
    themes = manifest["themes"]
    tiles = {t["name"]: t for t in manifest.get("pmtiles", [])}
    con = duckdb.connect()
    layers = {}
    for layer in infra.LAYERS:
        f = out_dir / f"{layer.name}.parquet"
        if not f.is_file() or layer.name not in themes:
            sys.exit(f"{layer.name}: no {f} in the manifest and on disk")
        x0, y0, x1, y1, countries = con.execute(f"""
            SELECT min(bbox.xmin), min(bbox.ymin), max(bbox.xmax), max(bbox.ymax),
                   count(DISTINCT country)
            FROM read_parquet('{f}')""").fetchone()
        layers[layer.name] = {
            "rows": themes[layer.name],
            "bytes": sizes[f.name] if sizes else f.stat().st_size,
            "row_groups": con.execute(f"SELECT count(DISTINCT row_group_id) "
                                      f"FROM parquet_metadata('{f}')").fetchone()[0],
            "bbox": [max(-180.0, round(x0, 6)), max(-90.0, round(y0, 6)),
                     min(180.0, round(x1, 6)), min(90.0, round(y1, 6))],
            "columns": [(r[0], "GEOMETRY" if r[1].startswith("GEOMETRY") else r[1])
                        for r in con.execute(f"DESCRIBE SELECT * FROM '{f}'").fetchall()],
            "countries": countries,
            "tiles": ({**tiles[layer.name], "bytes": sizes.get(tiles[layer.name]["file"],
                                                                tiles[layer.name]["bytes"])}
                      if sizes and layer.name in tiles else tiles.get(layer.name)),
        }
    return layers


# ---------- STAC ----------

def is_type(kind: str) -> list:
    """A filter on the geometry type, its multi-part form included (renderers
    differ on which one a multi-part tile feature reports)."""
    return ["in", ["geometry-type"], ["literal", [kind, f"Multi{kind}"]]]


def fields_read(node, out: set | None = None) -> set:
    """The feature properties a style's expressions read (`get`, `has`)."""
    out = set() if out is None else out
    if isinstance(node, list):
        if len(node) == 2 and node[0] in ("get", "has") and isinstance(node[1], str):
            out.add(node[1])
        for child in node:
            fields_read(child, out)
    elif isinstance(node, dict):
        for child in node.values():
            fields_read(child, out)
    return out


def style(name: str, tiles: dict, title: str) -> dict:
    """The layer's hand-made style (STYLES/<name>.json: Open Infrastructure
    Map's rules, colour by voltage or substance, labels), on this build's
    archive. It is used only if the archive carries what it reads: when the
    tile ladder had to drop properties, or the file is missing, the layer
    falls back to flat_style()."""
    path = STYLES / f"{name}.json"
    if not path.is_file():
        print(f"    {name}: no style in {STYLES}, the flat one is written", flush=True)
        return flat_style(name, tiles, title)
    drawn = json.loads(path.read_text())
    layers = drawn["layers"]
    other = sorted({l.get("source-layer") for l in layers} - {tiles["layer"]}, key=str)
    missing = sorted(fields_read([[l.get("filter"), l.get("paint"), l.get("layout")]
                                  for l in layers]) - set(tiles["properties"]))
    if other or missing:
        print(f"    {name}: the style reads {other or missing}, not in the archive: "
              f"the flat one is written", flush=True)
        return flat_style(name, tiles, title)
    return {
        "version": 8,
        "name": drawn.get("name") or f"{title}, Open Infrastructure Map colours",
        # Geobox draws a linked layer with this style from the start (its own
        # colours otherwise, the catalog's style one click away).
        "metadata": {"geobox:default": True},
        "glyphs": GLYPHS,
        "sources": {"data": {"type": "vector",
                             "url": f"pmtiles://{DATA_URL}/{tiles['file']}",
                             "attribution": OSM_ATTRIBUTION}},
        "layers": [{**l, "source": "data"} for l in layers],
    }


def flat_style(name: str, tiles: dict, title: str) -> dict:
    """The layer in Open Infrastructure Map's colour (COLORS): polygons
    filled, lines stroked, points as dots, each drawn from the geometry
    type, since most layers mix them (a substation is an outline or a node).
    Lines and dots that carry a rank (voltage, output, height) grow with it."""
    color = COLORS[name]
    layer = tiles["layer"]
    rank = infra.TILES[name].sort_key
    base = {"source": "data", "source-layer": layer}
    width = ["interpolate", ["linear"], ["zoom"], 2, 0.4, 13, 2.0]
    if rank and rank in tiles["properties"]:
        # 0 to 1 by the rank, so a 400 kV line is three times a 20 kV one.
        scale = ["min", 1, ["/", ["coalesce", ["to-number", ["get", rank]], 0],
                            {"voltage_kv": 400, "output_mw": 500, "height_m": 150}[rank]]]
        width = ["*", width, ["+", 1, ["*", 2, scale]]]
    return {
        "version": 8,
        "name": f"{title}, Open Infrastructure Map colours",
        "sources": {"data": {"type": "vector",
                             "url": f"pmtiles://{DATA_URL}/{tiles['file']}",
                             "attribution": OSM_ATTRIBUTION}},
        "layers": [
            {"id": f"{layer}-fill", "type": "fill", **base,
             "filter": is_type("Polygon"),
             "paint": {"fill-color": color, "fill-opacity": 0.4,
                       "fill-outline-color": color}},
            {"id": f"{layer}-line", "type": "line", **base,
             "filter": is_type("LineString"),
             "paint": {"line-color": color, "line-width": width}},
            {"id": f"{layer}-point", "type": "circle", **base,
             "filter": is_type("Point"),
             "paint": {"circle-color": color,
                       "circle-radius": ["interpolate", ["linear"], ["zoom"], 2, 1.5, 13, 4],
                       "circle-stroke-color": "#ffffff", "circle-stroke-width": 0.5}},
        ],
    }


def tile_parts(name: str, tiles: dict, title: str) -> tuple[dict, dict]:
    """The archive as a `visual` asset and the style as the default `style`
    asset; and the `rel: pmtiles` link. Sizes but no checksum, as the data
    asset: the next build replaces the file."""
    path = f"{DATASET_PREFIX}/latest/{tiles['file']}"
    assets = {
        "pmtiles": {
            "href": f"{PUBLIC_BASE}/{path}",
            "type": PMTILES_TYPE,
            "title": f"{title}, vector tiles",
            "description": f"PMTiles, layer `{tiles['layer']}`, zoom {tiles['min_zoom']} to "
                           f"{tiles['max_zoom']}, {tiles['tiles']:,} tiles; properties "
                           f"{', '.join(tiles['properties'])}. Coarse zooms are thinned, "
                           f"every feature is in zoom {tiles['max_zoom']}"
                           + (f" (rows where {tiles['where']}: the rest, small solar "
                              f"panel outlines, are in the GeoParquet only)"
                              if tiles.get("where") else "")
                           + f". Built with tylertoo {tiles['tylertoo']}.",
            "roles": ["visual"],
            "file:size": tiles["bytes"],
            "alternate": {"s3": {"href": f"s3://{BUCKET}/{path}",
                                 "title": f"S3 endpoint {S3_ENDPOINT}, path style"}},
        },
        "style": {
            "href": "./styles/default.json",
            "type": STYLE_TYPE,
            "title": "Open Infrastructure Map colours",
            "roles": ["style", "default"],
        },
    }
    link = {"rel": "pmtiles", "href": f"{PUBLIC_BASE}/{path}", "type": PMTILES_TYPE,
            "title": f"{title}, vector tiles", "pmtiles:layers": [tiles["layer"]]}
    return assets, link


def build_collection(name: str, agg: dict, docs: dict, interval: list[str],
                     updated: str) -> dict:
    title, description = LAYER_DOCS[name]
    thumb = THUMBS / f"{name}.png"
    tiles = agg.get("tiles")
    tile_assets, tile_link = tile_parts(name, tiles, title) if tiles else ({}, None)
    return {
        "type": "Collection",
        "stac_version": "1.1.0",
        "stac_extensions": [PORTOLAN_SCHEMA, TABLE_EXT, FILE_EXT, VERSION_EXT, ALTERNATE_EXT,
                            *([WEB_MAP_LINKS_EXT] if tiles else [])],
        "id": name,
        "title": title,
        "description": (
            f"{description} From OpenStreetMap, worldwide, following Open "
            f"Infrastructure Map's data model: {agg['rows']:,} rows in one GeoParquet "
            f"file ({agg['bytes'] / 1e6:,.0f} MB), Hilbert-sorted in row groups of "
            f"32,000, so a bbox filter or one on country or state reads only the groups "
            f"it touches. Read in place over HTTPS or through the anonymous S3 endpoint "
            f"{S3_ENDPOINT}. This collection reads latest/, which each build replaces."
        ),
        "keywords": ["OpenStreetMap", "OSM", "infrastructure", "GeoParquet", "worldwide",
                     infra_group(name), name.replace("_", " ")],
        "license": LICENSE,
        "attribution": attribution(name),
        "version": interval[-1][:10],
        "updated": updated,
        "providers": PROVIDERS,
        "extent": {"spatial": {"bbox": [agg["bbox"]]},
                   "temporal": {"interval": [interval]}},
        "table:row_count": agg["rows"],
        "table:primary_geometry": "geometry",
        "table:columns": [{"name": n, "type": t, "description": docs[n]}
                          for n, t in agg["columns"]],
        "assets": {
            "data": data_asset(name, agg),
            "thumbnail": {
                "href": "./thumbnail.png",
                "type": "image/png",
                "title": "World density of the layer",
                "roles": ["thumbnail"],
                "file:size": thumb.stat().st_size,
                "file:checksum": multihash(thumb),
            },
            **tile_assets,
        },
        "links": [
            {"rel": "root", "href": "../../catalog.json", "type": "application/json"},
            {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
            md_link("describedby", "./README.md", f"{title}: README"),
            md_link("agents", "./AGENTS.md", f"{title}: agent guide"),
            LICENSE_LINK,
            VIA_LINK,
            {"rel": "alternate", "href": f"{DATA_URL}/", "type": "text/html",
             "title": "Browse the latest files"},
            *([tile_link] if tile_link else []),
        ],
    }


def infra_group(name: str) -> str:
    return next(l.group for l in infra.LAYERS if l.name == name)


def build_root(collections: list[dict], interval: list[str], updated: str) -> dict:
    return {
        "type": "Catalog",
        "stac_version": "1.1.0",
        "stac_extensions": [PORTOLAN_SCHEMA, VERSION_EXT],
        "id": CATALOG_ID,
        "title": "GMWID, GeoMermaids World Infrastructures Dataset",
        "description": (
            "The world's power, telecoms, oil and gas, and water infrastructure from "
            "OpenStreetMap, as GeoParquet 2.0: the content of Open Infrastructure Map, "
            "with its data model (voltages in kV per circuit, outputs in MW, solar "
            "estimates, circuits and plants assembled from their relations) and every "
            f"OSM tag kept. Where OSM falls short, authoritative open sources complete "
            "it: each row says where it comes from (origin), and every build publishes "
            f"how OSM compares with each source (_coverage.json; {PAGE_URL}). "
            f"{len(collections)} layers, one whole-world file each. "
            f"Only the latest build is published. Data (c) OpenStreetMap "
            "contributors, ODbL 1.0. Not affiliated with Open Infrastructure Map."
        ),
        "version": interval[-1][:10],
        "updated": updated,
        "links": [
            {"rel": "self", "href": f"{CATALOG_URL}/catalog.json", "type": "application/json"},
            {"rel": "root", "href": "./catalog.json", "type": "application/json"},
            *({"rel": "child", "href": f"./{g}/catalog.json",
               "type": "application/json", "title": GROUPS[g][0]} for g in GROUPS),
            md_link("describedby", "./README.md", "Catalog README"),
            {"rel": "about", "href": PAGE_URL, "type": "text/html",
             "title": "GMWID: sources, enrichment, licences and coverage"},
            md_link("agents", "./AGENTS.md", "Catalog agent guide"),
            {"rel": "icon", "href": "./logo.png", "type": "image/png", "title": "Geomermaids"},
            LICENSE_LINK,
            VIA_LINK,
            {"rel": "related", "href": f"{PUBLIC_DATA}/ATTRIBUTION.txt", "type": "text/plain",
             "title": "Attribution, sources and their licences"},
            {"rel": "related", "href": f"{DATA_URL}/_coverage.json", "type": "application/json",
             "title": "OSM against authoritative sources (EIA, USWTDB, FCC, ORE, BOEM/BSEE, "
                      "OGIM, NSTA): how many each "
                      "reports, how many OSM has, what was added"},
            {"rel": "related", "href": f"{PUBLIC_DATA}/nsta/LICENSE.txt", "type": "text/plain",
             "title": "UK wells, platforms and pipelines OSM lacks, from the NSTA: a "
                      "separate folder, non-commercial licence, not ODbL"},
            {"rel": "related", "href": f"{DATA_URL}/abandoned/_manifest.json",
             "type": "application/json",
             "title": "Abandoned features, kept apart from the layers: the same layers and "
                      "schema in latest/abandoned/<layer>.parquet"},
            {"rel": "related", "href": f"{DATA_URL}/_regions.json", "type": "application/json",
             "title": "Every country and state slug, with its names and GAUL code"},
            {"rel": "related", "href": OIM_URL, "type": "text/html",
             "title": "Open Infrastructure Map, whose data model this follows"},
            {"rel": "vcs", "href": REPO_URL, "type": "text/html",
             "title": "Builder and catalog source"},
            {"rel": "issues", "href": f"{REPO_URL}/issues", "type": "text/html",
             "title": "Report a problem"},
            {"rel": "alternate", "href": SITE_URL, "type": "text/html",
             "title": "Project site"},
        ],
    }


def build_group(group: str, collections: list[dict], interval: list[str],
                updated: str) -> dict:
    title, description = GROUPS[group]
    return {
        "type": "Catalog",
        "stac_version": "1.1.0",
        "stac_extensions": [PORTOLAN_SCHEMA, VERSION_EXT],
        "id": f"{CATALOG_ID}-{group}",
        "title": f"{title} infrastructure",
        "description": f"{description} From OpenStreetMap, worldwide.",
        "version": interval[-1][:10],
        "updated": updated,
        "links": [
            {"rel": "root", "href": "../catalog.json", "type": "application/json"},
            {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
            *({"rel": "child", "href": f"./{c['id']}/collection.json",
               "type": "application/json", "title": c["title"]} for c in collections),
            md_link("describedby", "./README.md", f"{title} infrastructure: README"),
            md_link("agents", "./AGENTS.md", f"{title} infrastructure: agent guide"),
            LICENSE_LINK,
        ],
    }


def group_readme(cat: dict, collections: list[dict], aggs: dict) -> str:
    rows = "\n".join(
        f"| [{c['title']}](./{c['id']}/README.md) | `{c['id']}` | {aggs[c['id']]['rows']:,} | "
        f"{aggs[c['id']]['bytes'] / 1e6:,.0f} MB |" for c in collections)
    return f"""\
# {cat['title']}

{cat['description']}

| Collection | Layer | Rows | Size |
|---|---|---|---|
{rows}
"""


def group_agents(cat: dict, collections: list[dict]) -> str:
    listing = "\n".join(f"- `{c['id']}`: {c['title']}. {c['id']}/AGENTS.md" for c in collections)
    return f"""\
# {cat['title']}: agent guide

{cat['description']}

## Collections

{listing}

Every layer is one whole-world file, `{DATA_URL}/<layer>.parquet`; the
catalog's root AGENTS.md (../AGENTS.md) has the access and conventions.
"""


# ---------- markdown ----------

LICENSE_MD = """\
[ODbL 1.0](https://opendatacommons.org/licenses/odbl/1-0/). Credit
"© OpenStreetMap contributors", and keep a derived database under the ODbL.
The country and state columns come from FAO GAUL 2024 (CC BY 4.0) on land and
Marine Regions' EEZ union (CC BY 4.0) offshore; the full notice, with the
source extracts' dates, is in [ATTRIBUTION.txt]({attribution})."""

PROVENANCE = f"""\
Built from Geofabrik's nine continental extracts: osmium tags-filter keeps the
infrastructure of each (about 0.8%), osmium merge joins them, and
[infra.py]({REPO_URL}/blob/main/scripts/datasets/infra.py) exports the
geometries, assembles circuits and site relations, derives the typed columns
with Open Infrastructure Map's rules, assigns each feature to the country and
state holding a point on it, and writes one Hilbert-sorted file per layer, in
row groups of 32,000 rows with a bbox covering. Every file is checked
(geo footer, covering, GEOMETRY type, row groups, bboxes) before publication.
Features that touch no Geofabrik extract (mid-ocean cable nodes) are missing."""


def access_section(name: str) -> str:
    return f"""\
Over HTTPS, no credentials. A bbox filter reads only the row groups it
touches, here a box around Bayern:

```sql
INSTALL httpfs; LOAD httpfs;
SELECT count(*) FROM read_parquet('{DATA_URL}/{name}.parquet')
WHERE bbox.xmin <= 13.8 AND bbox.xmax >= 9.0 AND bbox.ymin <= 50.6 AND bbox.ymax >= 47.3;
```

A filter on country and state skips most row groups too (for Texas, 153 of
the towers' 1,245 are read), since the Hilbert order keeps neighbouring rows
together:

```sql
SELECT count(*) FROM read_parquet('{DATA_URL}/{name}.parquet')
WHERE country = 'US' AND state = 'texas';
```

The same file is `s3://{BUCKET}/{DATASET_PREFIX}/latest/{name}.parquet` on the
anonymous S3 endpoint `{S3_ENDPOINT}` (path-style, empty credentials)."""


def map_row(agg: dict) -> str:
    t = agg.get("tiles")
    if not t:
        return ""
    return (f"| Map | `{t['file']}`, PMTiles, zoom {t['min_zoom']} to {t['max_zoom']}, "
            f"{t['bytes'] / 1e6:,.0f} MB; style `styles/default.json` |\n")


def map_tip(agg: dict) -> str:
    t = agg.get("tiles")
    if not t:
        return ""
    return (f"- For a map, use the `rel: pmtiles` link (`{DATA_URL}/{t['file']}`, "
            f"source-layer `{t['layer']}`, zoom {t['min_zoom']} to {t['max_zoom']}, "
            f"properties {', '.join(t['properties'])}) with `styles/default.json`. "
            f"Coarse zooms are thinned; query the GeoParquet for counts."
            + (f" The map holds the rows where {t['where']}; small solar panel outlines "
               f"are in the GeoParquet only." if t.get("where") else "") + "\n")


def collection_readme(col: dict, agg: dict, interval: list[str]) -> str:
    schema = "\n".join(f"| `{c['name']}` | `{c['type']}` | {c['description']} |"
                       for c in col["table:columns"])
    return f"""\
# {col['title']}

{LAYER_DOCS[col['id']][1]}

| | |
|---|---|
| Rows | {agg['rows']:,} |
| File | `{col['id']}.parquet`, {agg['bytes'] / 1e6:,.0f} MB, {agg['row_groups']:,} row groups |
| Countries | {agg['countries']} |
| Extent | {shared.fmt_bbox(agg['bbox'])} (lon/lat) |
| Data as of | {interval[0]} (Geofabrik extracts) |
{map_row(agg)}| License | ODbL 1.0, © OpenStreetMap contributors |

## Access

{access_section(col['id'])}

## Schema

| Column | Type | Description |
|---|---|---|
{schema}

## Provenance

{PROVENANCE}

## License

{LICENSE_MD.format(attribution=f"{PUBLIC_DATA}/ATTRIBUTION.txt")}
"""


def collection_agents(col: dict, agg: dict) -> str:
    return f"""\
# {col['title']}: agent guide

{LAYER_DOCS[col['id']][1]} One row per OSM element, OGC:CRS84.

## Access

{access_section(col['id'])}

## Query tips

- One file for the whole world, `{DATA_URL}/{col['id']}.parquet`. Filter on
  `bbox` for a window (only the row groups it touches are read), or on
  `country` and `state` for a place (most row groups skipped; a row group on
  a border keeps a wide range of state names, so a few extra are read). Project the columns you need; `tags` and
  `geometry` are the heavy ones.
- `lifecycle` separates what exists (active) from construction, proposed,
  disused and abandoned features; filter on it for current infrastructure.
- Anything not promoted to a column is in `tags`, a MAP: `tags['key']`.
- Country and state are assigned from one point on each feature, so a long
  line or cable counts in one country only. They are a convenience for
  filtering, not a statement on borders.
{map_tip(agg)}- Data (c) OpenStreetMap contributors, ODbL 1.0: credit it.
"""


def root_readme(root: dict, collections: list[dict], aggs: dict, interval: list[str]) -> str:
    rows = "\n".join(
        f"| [{c['title']}](./{infra_group(c['id'])}/{c['id']}/README.md) | `{c['id']}` | "
        f"{aggs[c['id']]['rows']:,} | {aggs[c['id']]['bytes'] / 1e6:,.0f} MB |"
        for c in collections)
    return f"""\
# {root['title']}

{root['description']}

| Collection | Layer | Rows | Size |
|---|---|---|---|
{rows}

## Versions

Only `latest/` is published, and each build replaces it. This build's data is
as of {interval[0]} (the Geofabrik extracts' timestamps, listed in
ATTRIBUTION.txt).

## Access

Every layer is one whole-world file, `{DATA_URL}/<layer>.parquet`, readable in
place with HTTP range requests; a bbox filter reads only the row groups it
touches, and one on country and state skips most of the others. The same paths exist under
`s3://{BUCKET}/{DATASET_PREFIX}/latest/` on the anonymous S3 endpoint
`{S3_ENDPOINT}`. GeoPQ Workbench has the dataset built in as a repository.

## Provenance

{PROVENANCE}

## License

{LICENSE_MD.format(attribution=f"{PUBLIC_DATA}/ATTRIBUTION.txt")}

## Maintainer

Geomermaids, {CONTACT_EMAIL}. Source and issues: {REPO_URL}.
"""


def root_agents(collections: list[dict]) -> str:
    listing = "\n".join(f"- `{c['id']}`: {c['title']}. {infra_group(c['id'])}/{c['id']}/AGENTS.md"
                        for c in collections)
    return f"""\
# {CATALOG_ID}: agent guide

GMWID, the GeoMermaids World Infrastructures Dataset: OpenStreetMap
infrastructure (power, telecoms, oil and gas, water) as GeoParquet 2.0,
worldwide, completed from authoritative open sources where OSM falls short
(column `origin`; `{DATA_URL}/_coverage.json`; {PAGE_URL}). One collection
per layer, one file per layer. Only the latest build is published.

## Collections

{listing}

## Access

- `{DATA_URL}/<layer>.parquet` over HTTPS, no credentials (the collection's
  `data` asset), or the same path on the anonymous S3 endpoint `{S3_ENDPOINT}`,
  path-style, empty credentials.
- Filter on `bbox` (reads only the row groups it touches), or on `country`
  and `state` (skips most of them): rows are Hilbert-sorted.
- `{DATA_URL}/_regions.json` maps every `country`/`state` slug to its names
  and GAUL code.
- For a map: `{DATA_URL}/<layer>.pmtiles` (the collection's `rel: pmtiles`
  link, source-layer `<layer>`, zoom 13 at most), with the collection's
  `styles/default.json`. Coarse zooms are thinned, so count with the
  GeoParquet.

## Conventions

- Geometry is native Parquet GEOMETRY, OGC:CRS84; `bbox` is the covering.
- `country` is ISO 3166-1 alpha-2 (`_intl` on the high seas); `state` is the
  slug of the FAO GAUL 2024 first-level unit, or `_offshore`, `_intl`.
- Voltages are in kV (`voltages_kv` per circuit, `voltage_kv` the highest),
  outputs in MW, lengths in km, areas in m², heights in m.
- `lifecycle` is active, construction, proposed, disused or abandoned.
- `tags` holds every OSM tag. Data (c) OpenStreetMap contributors, ODbL 1.0.
"""


# ---------- build ----------

def build(out_dir: Path, dest: Path, *, attribution: str | None = None,
          sizes_from: str | None = None, updated: str | None = None) -> dict:
    """Render the catalog tree into dest (replaced). Returns the measures."""
    for layer in infra.LAYERS:
        if layer.name not in LAYER_DOCS:
            sys.exit(f"{layer.name}: no entry in LAYER_DOCS")
        if not (THUMBS / f"{layer.name}.png").is_file():
            sys.exit(f"missing thumbnail {THUMBS}/{layer.name}.png: run the thumbnails command")
    docs = column_docs()
    interval = read_as_of(attribution)
    updated = updated or now_rfc3339()
    aggs = measure(out_dir, remote_sizes(sizes_from) if sizes_from else None)
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True)
    collections = []
    for layer in infra.LAYERS:
        agg = aggs[layer.name]
        col = build_collection(layer.name, agg, docs, interval, updated)
        cdir = dest / layer.group / col["id"]
        if agg.get("tiles"):
            path = cdir / "styles" / "default.json"
            write_json(path, style(layer.name, agg["tiles"], col["title"]))
            col["assets"]["style"].update({"file:size": path.stat().st_size,
                                           "file:checksum": multihash(path)})
        write_json(cdir / "collection.json", col)
        shutil.copyfile(THUMBS / f"{layer.name}.png", cdir / "thumbnail.png")
        (cdir / "README.md").write_text(collection_readme(col, agg, interval))
        (cdir / "AGENTS.md").write_text(collection_agents(col, agg))
        collections.append(col)
    for group in GROUPS:
        members = [c for c in collections if infra_group(c["id"]) == group]
        cat = build_group(group, members, interval, updated)
        write_json(dest / group / "catalog.json", cat)
        (dest / group / "README.md").write_text(group_readme(cat, members, aggs))
        (dest / group / "AGENTS.md").write_text(group_agents(cat, members))
    root = build_root(collections, interval, updated)
    write_json(dest / "catalog.json", root)
    shutil.copyfile(LOGO, dest / "logo.png")
    (dest / "README.md").write_text(root_readme(root, collections, aggs, interval))
    (dest / "AGENTS.md").write_text(root_agents(collections))
    filedates.apply(dest, filedates.load(PUBLIC_DATA, *STAMPS))
    for doc in ("README.md", "AGENTS.md"):
        path = dest / doc
        path.write_text(f"{path.read_text().rstrip()}\n\n{filedates.DATES_MD}\n")
    return aggs


def check(tree: Path) -> int:
    # Metadata pass only: the data hrefs are 41,000 remote files.
    return shared.check(tree, *shared.LOCAL_DATA)


def publish(out_dir: Path, remote: str, *, attribution: str | None, sizes_from: str | None,
            dry_run: bool) -> None:
    with tempfile.TemporaryDirectory(prefix="infra-catalog-") as tmp:
        tree = Path(tmp) / "catalog"
        aggs = build(out_dir, tree, attribution=attribution, sizes_from=sizes_from)
        print(f"  rendered {len(aggs)} collections, "
              f"{sum(a['rows'] for a in aggs.values()):,} rows")
        if check(tree):
            sys.exit("catalog failed rashid; not uploading")
        shared.upload(tree, remote, CATALOG_PREFIX, dry_run=dry_run)


# ---------- thumbnails ----------

# Open Infrastructure Map's colours, as GeoPQ Workbench draws the layers.
COLORS = {
    "power_line": "#c73030", "power_circuit": "#b54eb2", "power_tower": "#444444",
    "power_substation": "#7c4544", "power_plant": "#6b5947", "power_generator": "#726ba9",
    "power_switchgear": "#1e1e1e", "power_other": "#999999", "telecom_cable": "#61637a",
    "telecom_building": "#7d59ab", "telecom_location": "#61637a", "telecom_mast": "#61637a",
    "telecom_antenna": "#61637a", "utility_pole": "#444444", "street_cabinet": "#61637a",
    "pipeline": "#ea972d", "petroleum_site": "#6b6b6b", "petroleum_well": "#6b6b6b",
    "offshore_platform": "#6b6b6b", "pipeline_feature": "#6b6b6b", "marker": "#8a8a8a",
    "water_treatment_plant": "#7bbaac", "wastewater_plant": "#c19653",
    "pumping_station": "#7b7cba", "water_tower": "#7b7cba", "water_well": "#7b7cba",
    "pressurised_waterway": "#7b7cba",
}
WORLD = (-180.0, -60.0, 180.0, 84.0)


def thumbnails(out_dir: Path, names: list[str]) -> None:
    """A world density map per layer: the count of features per cell of a
    grid, log-scaled, in the layer's colour. Points and lines alike are
    placed by their bbox centre, so 40 M towers draw in a second."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import numpy as np
    from matplotlib.colors import LinearSegmentedColormap
    from thumbnails import BACKGROUND, frame

    x0, y0, x1, y1, aspect = frame(*WORLD)
    nx, ny = 600, 400
    con = duckdb.connect()
    THUMBS.mkdir(parents=True, exist_ok=True)
    for name in names:
        glob = str(out_dir / f"{name}.parquet")
        cells = con.execute(f"""
            SELECT floor(((bbox.xmin + bbox.xmax) / 2 - {x0}) / {(x1 - x0) / nx})::INT AS i,
                   floor(((bbox.ymin + bbox.ymax) / 2 - {y0}) / {(y1 - y0) / ny})::INT AS j,
                   count(*) AS n
            FROM read_parquet('{glob}') GROUP BY 1, 2""").fetchall()
        grid = np.zeros((ny, nx))
        for i, j, n in cells:
            if 0 <= i < nx and 0 <= j < ny:
                grid[j, i] = n
        cmap = LinearSegmentedColormap.from_list(name, [BACKGROUND, COLORS[name]])
        fig = plt.figure(figsize=(6, 4), dpi=100)
        ax = fig.add_axes((0, 0, 1, 1))
        ax.imshow(np.log1p(grid), origin="lower", extent=(x0, x1, y0, y1), cmap=cmap,
                  vmin=0, vmax=max(np.log1p(grid).max(), 1) * 0.8, interpolation="nearest")
        ax.set_aspect(aspect)
        ax.axis("off")
        fig.patch.set_facecolor(BACKGROUND)
        path = THUMBS / f"{name}.png"
        fig.savefig(path, dpi=100, facecolor=BACKGROUND)
        plt.close(fig)
        print(f"  {name:24} {int(grid.sum()):>11,} features -> {path.relative_to(REPO)}")


# ---------- CLI ----------

def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)

    b = sub.add_parser("build", help="render the catalog tree")
    b.add_argument("--out-dir", type=Path, required=True, help="infra.py output (latest/)")
    b.add_argument("--dest", type=Path, required=True)
    b.add_argument("--attribution", help="ATTRIBUTION.txt path or URL (default: published)")
    b.add_argument("--remote-sizes", metavar="REMOTE",
                   help="take file sizes from this rclone dataset prefix, not the out dir")

    c = sub.add_parser("check", help="rashid pass over a rendered tree")
    c.add_argument("tree", type=Path)

    u = sub.add_parser("publish", help="build, check, upload to <remote>/catalog/")
    u.add_argument("--out-dir", type=Path, required=True)
    u.add_argument("--remote", required=True,
                   help="rclone path of the dataset prefix, e.g. parquetry:parquetry/gmwid")
    u.add_argument("--attribution")
    u.add_argument("--remote-sizes", metavar="REMOTE")
    u.add_argument("--dry-run", action="store_true")

    t = sub.add_parser("thumbnails", help="render catalog/thumbnails/gmwid/<layer>.png")
    t.add_argument("--out-dir", type=Path, required=True)
    t.add_argument("--layers", nargs="*", default=[l.name for l in infra.LAYERS])

    args = p.parse_args()
    if args.cmd == "build":
        aggs = build(args.out_dir, args.dest, attribution=args.attribution,
                     sizes_from=args.remote_sizes)
        print(f"wrote {args.dest}/ ({sum(a['rows'] for a in aggs.values()):,} rows "
              f"over {len(aggs)} collections)")
    elif args.cmd == "check":
        sys.exit(check(args.tree))
    elif args.cmd == "publish":
        publish(args.out_dir, args.remote, attribution=args.attribution,
                sizes_from=args.remote_sizes, dry_run=args.dry_run)
    elif args.cmd == "thumbnails":
        thumbnails(args.out_dir, args.layers)


if __name__ == "__main__":
    main()
