#!/usr/bin/env python3
"""
Render, validate and publish the Portolan catalog for the Rhode Island layers.

  ri/catalog/catalog.json                        root: Rhode Island
  ri/catalog/<theme>/catalog.json                one sub-catalog per theme
  ri/catalog/<theme>/<layer>/collection.json     one per layer

ri.py's THEMES and ri_layers.csv drive it, through arcgis_catalog.py (which
the other states' catalogs share). Counts, sizes, checksums, titles and the
producers' own descriptions come from each theme's _manifest.json, local
(--out-dir) or published. `updated` and `checked` come from the `ri` file
stamp (scripts/filedates.py). Spec: portolan-spec v0.3.0. Validator: rashid,
through scripts/catalog.py.

Usage:
  python3 scripts/datasets/ri_catalog.py build --dest build/ri-catalog [--out-dir out/ri]
  python3 scripts/datasets/ri_catalog.py check build/ri-catalog
  python3 scripts/datasets/ri_catalog.py publish --remote parquetry:parquetry/ri [--out-dir out/ri]
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from catalog import BUCKET, CONTACT_EMAIL, PUBLIC_BASE, S3_ENDPOINT, SITE_URL  # noqa: E402
from datasets import arcgis_catalog  # noqa: E402
from datasets.ri import CREDIT, PORTAL, PROFILE as LAYERS, THEMES  # noqa: E402

PUBLIC_DATA = f"{PUBLIC_BASE}/ri"
CATALOG_ID = "ri-gis"
TITLE = "Rhode Island: statewide GIS layers"

LICENSE_LINK = {
    "rel": "license",
    "href": PORTAL,
    "type": "text/html",
    "title": "RIGIS licence agreement: on each layer's page",
}
VIA_LINK = {
    "rel": "via",
    "href": PORTAL,
    "type": "text/html",
    "title": "RIGIS, where the layers are listed",
}
PROVIDERS = [
    {
        "name": "RIGIS and Rhode Island's agencies",
        "description": "The Rhode Island Geographic Information System consortium, its data "
                       "hosted by the University of Rhode Island's Environmental Data Center; "
                       "the agencies and partners producing the layers it lists (E-911, the "
                       "Department of Environmental Management, the Coastal Resources "
                       "Management Council, the Division of Statewide Planning, RIDOT, RIPTA, "
                       "the Department of Health and others).",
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
    "RIGIS licence agreement: the producers, the RIGIS consortium, the State of Rhode Island "
    "and the University of Rhode Island provide the layers as is, without warranty, and are "
    "not liable for any loss or damage from their use. Acknowledge both RIGIS and the layer's "
    "producer in anything derived from it. The E-911 layers are maintained for the state's "
    "E-911 mapping, not for other purposes.")
TERMS = {"attribution": CREDIT, "license": LICENSE_LINK, "via": VIA_LINK,
         "providers": PROVIDERS, "license_md": LICENSE_MD, "keyword": "Rhode Island",
         "sources": PORTAL}


def terms(theme: str) -> dict:
    return TERMS


def theme_about(theme: str) -> str:
    return f"Rhode Island's statewide layers on {THEMES[theme].lower()}"


def root_description(themes: list[dict], total: int) -> str:
    return (
        f"Statewide vector layers of Rhode Island, from the services listed on RIGIS, the Rhode "
        f"Island Geographic Information System, republished as GeoParquet and PMTiles: {total} "
        f"collections in {len(themes)} themes, from the E-911 address points and roads and the "
        f"municipal zoning and land use to the conservation lands, wetlands and soils, the "
        f"coastal features of Narragansett Bay, storm surge and sea level rise, RIPTA's bus "
        f"routes and the historic sites. Columns and values unchanged, every layer in NAD83 / "
        f"Rhode Island (EPSG:3438, US survey feet). Credit: {CREDIT}.")


def root_license_md(themes: list[dict]) -> str:
    return LICENSE_MD


def root_agents_md(themes: list[dict], listing: str) -> str:
    return f"""\
Rhode Island's statewide layers as GeoParquet, one sub-catalog per theme.

{listing}

Layout: `{PUBLIC_DATA}/<theme>/<layer>.parquet`, anonymous S3 at
`s3://{BUCKET}/ri/` on `{S3_ENDPOINT}`. Coordinates are in EPSG:3438
(NAD83 / Rhode Island, US survey feet) for every layer: transform a lon/lat
point before filtering on `bbox`, and give distances in feet (1 m = 3.2808
ft). No statewide parcels: RIGIS publishes none. Source: RIGIS {PORTAL}.
Credit: {CREDIT}, as the RIGIS licence asks."""


PROFILE = arcgis_catalog.CatalogProfile(
    layers=LAYERS, state="Rhode Island", catalog_id=CATALOG_ID, title=TITLE, terms=terms,
    theme_about=theme_about, root_description=root_description,
    root_license_md=root_license_md, root_agents_md=root_agents_md,
    region=[-71.91, 41.09, -71.08, 42.02],
    example=(351_249, 272_407, "EPSG:3438", 6562,
             "within 2 km (6,562 ft) of the State House in Providence (EPSG:3438)"))


if __name__ == "__main__":
    arcgis_catalog.main(PROFILE, __doc__)
