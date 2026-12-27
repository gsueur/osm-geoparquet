#!/usr/bin/env python3
"""
Render, validate and publish the Portolan catalog for the Pacific Crest Trail layers.

  pacific-crest-trail/catalog/catalog.json                       root
  pacific-crest-trail/catalog/<theme>/catalog.json               one sub-catalog per theme
  pacific-crest-trail/catalog/<theme>/<layer>/collection.json    one per layer

pacific_crest_trail.py's THEMES and pacific_crest_trail_layers.csv drive it, through
arcgis_catalog.py (which the state and trail catalogs share). Counts, sizes,
checksums, titles and the publisher's own descriptions come from each
theme's _manifest.json, local (--out-dir) or published. `updated` and
`checked` come from the `pacific-crest-trail` file stamp (scripts/filedates.py).
Spec: portolan-spec v0.3.0. Validator: rashid, through scripts/catalog.py.

Usage:
  python3 scripts/datasets/pacific_crest_trail_catalog.py build --dest build/pct-catalog [--out-dir out/pct]
  python3 scripts/datasets/pacific_crest_trail_catalog.py check build/pct-catalog
  python3 scripts/datasets/pacific_crest_trail_catalog.py publish --remote parquetry:parquetry/pacific-crest-trail [--out-dir out/pct]
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from catalog import BUCKET, CONTACT_EMAIL, PUBLIC_BASE, S3_ENDPOINT, SITE_URL  # noqa: E402
from datasets import arcgis_catalog  # noqa: E402
from datasets.pacific_crest_trail import (CREDIT, PORTAL, PROFILE as LAYERS, THEMES,  # noqa: E402
                                         CENTERLINE_ITEM)

PUBLIC_DATA = f"{PUBLIC_BASE}/pacific-crest-trail"
CATALOG_ID = "pacific-crest-trail"
TITLE = "Pacific Crest National Scenic Trail"

LICENSE_LINK = {
    "rel": "license",
    "href": PORTAL,
    "type": "text/html",
    "title": "Pacific Crest Trail Association: the centerline CC BY 4.0, the other layers no licence stated",
}
VIA_LINK = {
    "rel": "via",
    "href": PORTAL,
    "type": "text/html",
    "title": "The Pacific Crest Trail Association's data page",
}
PROVIDERS = [
    {
        "name": "Pacific Crest Trail Association",
        "description": "Maintains the PCT's authoritative centerline and its official half-mile markers, re-created each January.",
        "url": "https://www.pcta.org/",
        "roles": ["producer", "licensor"],
    },
    {
        "name": "Geomermaids",
        "description": "Converted the layers to GeoParquet, tiled them, computed the route "
                       "and the trail miles, and maintains and hosts this catalog and its data.",
        "url": SITE_URL,
        "email": CONTACT_EMAIL,
        "roles": ["processor", "host"],
    },
]
LICENSE_MD = "Credit the Pacific Crest Trail Association. Its centerline is licensed CC BY 4.0; its other layers (the mile markers, the trail towns) state no licence."
TERMS = {"attribution": CREDIT, "license": LICENSE_LINK, "via": VIA_LINK,
         "providers": PROVIDERS, "license_md": LICENSE_MD, "keyword": "Pacific Crest Trail",
         "sources": PORTAL}


def terms(theme: str) -> dict:
    return TERMS


CENTERLINE_TERMS = TERMS | {
    "spdx": "CC-BY-4.0",
    "license": {"rel": "license", "href": CENTERLINE_ITEM, "type": "text/html",
                "title": "Pacific Crest Trail Centerline: CC BY 4.0"},
    "license_md": "Credit the Pacific Crest Trail Association. Licensed CC BY 4.0."}


def layer_terms(theme: str, name: str) -> dict | None:
    return CENTERLINE_TERMS if name == "centerline" else None



def theme_about(theme: str) -> str:
    return f"The Pacific Crest Trail's {THEMES[theme].lower()}"


def root_description(themes: list[dict], total: int) -> str:
    return (
        f"The Pacific Crest Trail, from the Mexican border to Canada, from the Pacific Crest Trail Association's layers, republished as GeoParquet and PMTiles. {total} collections in {len(themes)} themes: PCTA's authoritative centerline and official half-mile markers, and the trail towns for resupply. Added "
        f"here for measuring distances along the trail: the route (the centerline cut at the half-mile markers, in "
        f"official PCT miles) and each town's trail mile. Otherwise columns and values "
        f"unchanged, every layer in WGS 84 (EPSG:4326). Credit: {CREDIT}.")


def root_license_md(themes: list[dict]) -> str:
    return LICENSE_MD


def root_agents_md(themes: list[dict], listing: str) -> str:
    return f"""\
The Pacific Crest Trail's layers as GeoParquet, one sub-catalog per theme.

{listing}

Layout: `{PUBLIC_DATA}/<theme>/<layer>.parquet`, anonymous S3 at
`s3://{BUCKET}/pacific-crest-trail/` on `{S3_ENDPOINT}`. Coordinates are lon/lat in
WGS 84 (EPSG:4326) for every layer: filter on `bbox` in degrees, and
transform to a projected CRS (EPSG:5070 for the conterminous US) before
measuring lengths or areas. Distances along the trail: trail/route has the
trail in order from the Mexican border (seq) with mile_from and mile_to in
official PCT miles, cut at PCTA's half-mile markers (trail/mile_markers), so they match the
guidebooks; length_m is a row's length on the GIS line. Every town
has trail_mile and trail_offset_m (metres from the trail): the walking
distance between two is the difference of their trail_mile, never a
straight line; an offset over 500 m means the access and the mile are
uncertain. One line: ST_LineMerge(ST_Collect(list(geometry ORDER BY seq))).
The markers also carry southbound miles (Mile_SoBo). The route ends at the Canadian border, about mile 2,655.8: the last miles to Manning Park are not mapped. Source: {PORTAL}. Credit: {CREDIT}."""


PROFILE = arcgis_catalog.CatalogProfile(
    layers=LAYERS, state="Pacific Crest Trail", catalog_id=CATALOG_ID, title=TITLE, terms=terms,
    theme_about=theme_about, root_description=root_description,
    root_license_md=root_license_md, root_agents_md=root_agents_md, layer_terms=layer_terms,
    region=[-123.5, 32.4, -116.2, 49.2],
    example=(-121.711, 45.331, "EPSG:4326", 0.02,
             "within about 2 km (0.02 degree) of Timberline Lodge, Mount Hood, Oregon (EPSG:4326)"))


if __name__ == "__main__":
    arcgis_catalog.main(PROFILE, __doc__)
