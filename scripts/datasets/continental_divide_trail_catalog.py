#!/usr/bin/env python3
"""
Render, validate and publish the Portolan catalog for the Continental Divide Trail layers.

  continental-divide-trail/catalog/catalog.json                       root
  continental-divide-trail/catalog/<theme>/catalog.json               one sub-catalog per theme
  continental-divide-trail/catalog/<theme>/<layer>/collection.json    one per layer

continental_divide_trail.py's THEMES and continental_divide_trail_layers.csv drive it, through
arcgis_catalog.py (which the state and trail catalogs share). Counts, sizes,
checksums, titles and the publisher's own descriptions come from each
theme's _manifest.json, local (--out-dir) or published. `updated` and
`checked` come from the `continental-divide-trail` file stamp (scripts/filedates.py).
Spec: portolan-spec v0.3.0. Validator: rashid, through scripts/catalog.py.

Usage:
  python3 scripts/datasets/continental_divide_trail_catalog.py build --dest build/cdt-catalog [--out-dir out/cdt]
  python3 scripts/datasets/continental_divide_trail_catalog.py check build/cdt-catalog
  python3 scripts/datasets/continental_divide_trail_catalog.py publish --remote parquetry:parquetry/continental-divide-trail [--out-dir out/cdt]
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from catalog import BUCKET, CONTACT_EMAIL, PUBLIC_BASE, S3_ENDPOINT, SITE_URL  # noqa: E402
from datasets import arcgis_catalog  # noqa: E402
from datasets.continental_divide_trail import (CREDIT, PORTAL, PROFILE as LAYERS, THEMES,  # noqa: E402
                                              MARKERS_ITEM, SECTIONS_ITEM)

PUBLIC_DATA = f"{PUBLIC_BASE}/continental-divide-trail"
CATALOG_ID = "continental-divide-trail"
TITLE = "Continental Divide National Scenic Trail"

LICENSE_LINK = {
    "rel": "license",
    "href": PORTAL,
    "type": "text/html",
    "title": "Continental Divide Trail Coalition: the sections and the mile markers marked CC BY, the other layers no licence stated",
}
VIA_LINK = {
    "rel": "via",
    "href": PORTAL,
    "type": "text/html",
    "title": "The Continental Divide Trail Coalition's maps and data page",
}
PROVIDERS = [
    {
        "name": "Continental Divide Trail Coalition",
        "description": "Maintains the CDT's route, sections and official half-mile markers, and its hiker layers.",
        "url": "https://cdtcoalition.org/",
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
LICENSE_MD = "Credit the Continental Divide Trail Coalition. Its sections and mile markers are marked CC BY (no version stated); its other layers state no licence."
TERMS = {"attribution": CREDIT, "license": LICENSE_LINK, "via": VIA_LINK,
         "providers": PROVIDERS, "license_md": LICENSE_MD, "keyword": "Continental Divide Trail",
         "sources": PORTAL}


def terms(theme: str) -> dict:
    return TERMS


def by_terms(item: str, what: str) -> dict:
    return TERMS | {
        "license": {"rel": "license", "href": item, "type": "text/html",
                    "title": f"{what}: marked CC BY by CDTC (no version stated)"},
        "license_md": "Credit the Continental Divide Trail Coalition. Marked CC BY by CDTC "
                      "(no version stated)."}


BY = {"sections": by_terms(SECTIONS_ITEM, "CDT Trail Sections"),
      "mile_markers": by_terms(MARKERS_ITEM, "CDT Mile Markers")}


def layer_terms(theme: str, name: str) -> dict | None:
    return BY.get(name)



def theme_about(theme: str) -> str:
    return f"The Continental Divide Trail's {THEMES[theme].lower()}"


def root_description(themes: list[dict], total: int) -> str:
    return (
        f"The Continental Divide Trail, from the Mexican border at Crazy Cook to Waterton Lake, from the Continental Divide Trail Coalition's layers, republished as GeoParquet and PMTiles. {total} collections in {len(themes)} themes: CDTC's sections (the primary route and two alternates) and official half-mile markers; parking, trailheads and mail drops, campgrounds, national park backcountry campsites and water caches; gateway communities and post offices. Added "
        f"here for measuring distances along the trail: the route (the primary route's sections joined and cut at the half-mile markers, in "
        f"official CDT miles) and each facility and town's trail mile. Otherwise columns and values "
        f"unchanged, every layer in WGS 84 (EPSG:4326). Credit: {CREDIT}.")


def root_license_md(themes: list[dict]) -> str:
    return LICENSE_MD


def root_agents_md(themes: list[dict], listing: str) -> str:
    return f"""\
The Continental Divide Trail's layers as GeoParquet, one sub-catalog per theme.

{listing}

Layout: `{PUBLIC_DATA}/<theme>/<layer>.parquet`, anonymous S3 at
`s3://{BUCKET}/continental-divide-trail/` on `{S3_ENDPOINT}`. Coordinates are lon/lat in
WGS 84 (EPSG:4326) for every layer: filter on `bbox` in degrees, and
transform to a projected CRS (EPSG:5070 for the conterminous US) before
measuring lengths or areas. Distances along the trail: trail/route has the
trail in order from Crazy Cook (seq) with mile_from and mile_to in
official CDT miles, cut at CDTC's half-mile markers (trail/mile_markers), so they match the
guidebooks; length_m is a row's length on the GIS line. Every facility and town
has trail_mile and trail_offset_m (metres from the trail): the walking
distance between two is the difference of their trail_mile, never a
straight line; an offset over 500 m means the access and the mile are
uncertain. One line: ST_LineMerge(ST_Collect(list(geometry ORDER BY seq))).
The route is the primary route only (CDT_Label 'CDT Primary Route'); the markers of the alternates (Label 'CDT Chief Mountain Route', 'CDT Tonahutu Creek Route', 'Great Divide Trail') count from 0 on their own. The last miles past the final marker run into Canada, to Waterton. Source: {PORTAL}. Credit: {CREDIT}."""


PROFILE = arcgis_catalog.CatalogProfile(
    layers=LAYERS, state="Continental Divide Trail", catalog_id=CATALOG_ID, title=TITLE, terms=terms,
    theme_about=theme_about, root_description=root_description,
    root_license_md=root_license_md, root_agents_md=root_agents_md, layer_terms=layer_terms,
    region=[-114.2, 31.3, -104.9, 49.2],
    example=(-106.326, 38.497, "EPSG:4326", 0.02,
             "within about 2 km (0.02 degree) of Monarch Pass, Colorado (EPSG:4326)"))


if __name__ == "__main__":
    arcgis_catalog.main(PROFILE, __doc__)
