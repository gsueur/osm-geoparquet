#!/usr/bin/env python3
"""
Render, validate and publish the Portolan catalog for the Connecticut layers.

  ct/catalog/catalog.json                        root: Connecticut
  ct/catalog/<theme>/catalog.json                one sub-catalog per theme
  ct/catalog/<theme>/<layer>/collection.json     one per layer

ct.py's THEMES and ct_layers.csv drive it, through arcgis_catalog.py (which
the other states' catalogs share). Counts, sizes, checksums, titles and the
producers' own descriptions come from each theme's _manifest.json, local
(--out-dir) or published. `updated` and `checked` come from the `ct` file
stamp (scripts/filedates.py). Spec: portolan-spec v0.3.0. Validator: rashid,
through scripts/catalog.py.

Usage:
  python3 scripts/datasets/ct_catalog.py build --dest build/ct-catalog [--out-dir out/ct]
  python3 scripts/datasets/ct_catalog.py check build/ct-catalog
  python3 scripts/datasets/ct_catalog.py publish --remote parquetry:parquetry/ct [--out-dir out/ct]
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from catalog import BUCKET, CONTACT_EMAIL, PUBLIC_BASE, S3_ENDPOINT, SITE_URL  # noqa: E402
from datasets import arcgis_catalog  # noqa: E402
from datasets.ct import CREDIT, PORTAL, PROFILE as LAYERS, THEMES  # noqa: E402

PUBLIC_DATA = f"{PUBLIC_BASE}/ct"
CATALOG_ID = "ct-gis"
TITLE = "Connecticut: statewide GIS layers"

LICENSE_LINK = {
    "rel": "license",
    "href": "https://creativecommons.org/publicdomain/zero/1.0/",
    "type": "text/html",
    "title": "CC0 1.0, as most layers' publishers mark them (the others state no licence)",
}
VIA_LINK = {
    "rel": "via",
    "href": PORTAL,
    "type": "text/html",
    "title": "The CT Geodata Portal, where the layers are listed",
}
PROVIDERS = [
    {
        "name": "The State of Connecticut",
        "description": "The agencies publishing the layers on the CT Geodata Portal: the "
                       "Department of Energy and Environmental Protection (DEEP), the "
                       "Department of Transportation (CTDOT) and the CT GIS Office (Office of "
                       "Policy and Management), with the municipalities' assessors for the "
                       "parcels.",
        "url": PORTAL,
        "roles": ["producer", "licensor"],
    },
    {
        "name": "Geomermaids",
        "description": "Converted the layers to GeoParquet, tiled them, and maintains and "
                       "hosts this catalog and its data.",
        "url": SITE_URL,
        "email": CONTACT_EMAIL,
        "roles": ["processor", "host"],
    },
]
LICENSE_MD = (
    "Most layers are dedicated to the public domain (CC0 1.0) by their publisher. The others "
    "state no licence, only a disclaimer: CTDOT's layers are for information, not engineering "
    "or legal use, and DEEP does not guarantee that its data is complete or free of error. "
    "The soils are the USDA NRCS's SSURGO, public domain. The parcels leave out the owner "
    "names and mailing addresses.")
TERMS = {"attribution": CREDIT, "license": LICENSE_LINK, "via": VIA_LINK,
         "providers": PROVIDERS, "license_md": LICENSE_MD, "keyword": "Connecticut",
         "sources": PORTAL}


def terms(theme: str) -> dict:
    return TERMS


def theme_about(theme: str) -> str:
    return f"Connecticut's statewide layers on {THEMES[theme].lower()}"


def root_description(themes: list[dict], total: int) -> str:
    return (
        f"Statewide vector layers of Connecticut, from the services listed on the CT Geodata "
        f"Portal, republished as GeoParquet and PMTiles: {total} collections in {len(themes)} "
        f"themes, from the statewide parcels with their assessor records and CTDOT's roads, "
        f"speed limits, transit and drainage network to DEEP's water quality, watersheds, "
        f"coast of Long Island Sound, habitats, geology and open space, and the broadband "
        f"data. Columns and values unchanged but for the parcel owner names, every layer in "
        f"NAD83(2011) / Connecticut (EPSG:6434, US survey feet). Credit: {CREDIT}.")


def root_license_md(themes: list[dict]) -> str:
    return LICENSE_MD


def root_agents_md(themes: list[dict], listing: str) -> str:
    return f"""\
Connecticut's statewide layers as GeoParquet, one sub-catalog per theme.

{listing}

Layout: `{PUBLIC_DATA}/<theme>/<layer>.parquet`, anonymous S3 at
`s3://{BUCKET}/ct/` on `{S3_ENDPOINT}`. Coordinates are in EPSG:6434
(NAD83(2011) / Connecticut, US survey feet) for every layer: transform a
lon/lat point before filtering on `bbox`, and give distances in feet (1 m =
3.2808 ft). `cadastre/parcels.parquet` is the CT GIS Office's statewide
parcel layer joined to the towns' assessor (CAMA) records, without owner
names. Source: the CT Geodata Portal {PORTAL}. Credit: {CREDIT}."""


PROFILE = arcgis_catalog.CatalogProfile(
    layers=LAYERS, state="Connecticut", catalog_id=CATALOG_ID, title=TITLE, terms=terms,
    theme_about=theme_about, root_description=root_description,
    root_license_md=root_license_md, root_agents_md=root_agents_md,
    region=[-73.73, 40.95, -71.78, 42.05],
    example=(1_018_470, 839_114, "EPSG:6434", 6562,
             "within 2 km (6,562 ft) of the State Capitol in Hartford (EPSG:6434)"))


if __name__ == "__main__":
    arcgis_catalog.main(PROFILE, __doc__)
