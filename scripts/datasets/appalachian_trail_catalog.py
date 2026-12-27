#!/usr/bin/env python3
"""
Render, validate and publish the Portolan catalog for the Appalachian Trail
layers.

  appalachian-trail/catalog/catalog.json                       root
  appalachian-trail/catalog/<theme>/catalog.json               one sub-catalog per theme
  appalachian-trail/catalog/<theme>/<layer>/collection.json    one per layer

appalachian_trail.py's THEMES and appalachian_trail_layers.csv drive it,
through arcgis_catalog.py (which the state catalogs share). Counts, sizes,
checksums, titles and the park's own descriptions come from each theme's
_manifest.json, local (--out-dir) or published. `updated` and `checked` come
from the `appalachian-trail` file stamp (scripts/filedates.py). Spec:
portolan-spec v0.3.0. Validator: rashid, through scripts/catalog.py.

Usage:
  python3 scripts/datasets/appalachian_trail_catalog.py build --dest build/at-catalog [--out-dir out/at]
  python3 scripts/datasets/appalachian_trail_catalog.py check build/at-catalog
  python3 scripts/datasets/appalachian_trail_catalog.py publish --remote parquetry:parquetry/appalachian-trail [--out-dir out/at]
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from catalog import BUCKET, CONTACT_EMAIL, PUBLIC_BASE, S3_ENDPOINT, SITE_URL  # noqa: E402
from datasets import arcgis_catalog  # noqa: E402
from datasets.appalachian_trail import (ATC_MAP, ATC_POINTS_ITEM, CREDIT, PORTAL,  # noqa: E402
                                        PROFILE as LAYERS, THEMES)

PUBLIC_DATA = f"{PUBLIC_BASE}/appalachian-trail"
CATALOG_ID = "appalachian-trail"
TITLE = "Appalachian National Scenic Trail"

LICENSE_LINK = {
    "rel": "license",
    "href": PORTAL,
    "type": "text/html",
    "title": "National Park Service terms of use (the web map's page): general reference, "
             "provided as is",
}
VIA_LINK = {
    "rel": "via",
    "href": PORTAL,
    "type": "text/html",
    "title": "The Appalachian National Scenic Trail's interactive web map, where the layers are listed",
}
PROVIDERS = [
    {
        "name": "National Park Service, Appalachian National Scenic Trail",
        "description": "The park (NPS APPA), which maintains the trail's centerline, facilities "
                       "and land tracts with the Appalachian Trail Conservancy.",
        "url": "https://www.nps.gov/appa/",
        "roles": ["producer", "licensor"],
    },
    {
        "name": "Appalachian Trail Conservancy",
        "description": "Co-producer of the trail's data with the park.",
        "url": "https://appalachiantrail.org/",
        "roles": ["producer"],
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
    f"Credit {CREDIT}. The National Park Service provides the data as is, without warranty, "
    f"for general reference: it is not a legal document, and it changes over time.")
TERMS = {"attribution": CREDIT, "license": LICENSE_LINK, "via": VIA_LINK,
         "providers": PROVIDERS, "license_md": LICENSE_MD, "keyword": "Appalachian Trail",
         "sources": PORTAL}


def terms(theme: str) -> dict:
    return TERMS


# ATC's half-mile points: the Conservancy's own layer, from its public map.
ATC_CREDIT = "Appalachian Trail Conservancy"
ATC_TERMS = {
    "attribution": ATC_CREDIT,
    "license": {"rel": "license", "href": ATC_POINTS_ITEM, "type": "text/html",
                "title": "The Appalachian Trail Conservancy's public layer (no licence stated): "
                         "credit the Conservancy"},
    "via": {"rel": "via", "href": ATC_MAP, "type": "text/html",
            "title": "The Appalachian Trail Conservancy's public map, where the layer is shown"},
    "providers": [
        {"name": "Appalachian Trail Conservancy",
         "description": "Publishes the official A.T. mileage as points every half mile from "
                        "Springer Mountain.",
         "url": "https://appalachiantrail.org/", "roles": ["producer", "licensor"]},
        PROVIDERS[-1]],
    "license_md": ("Credit the Appalachian Trail Conservancy. A public layer of the "
                   "Conservancy's map; no licence is stated."),
    "keyword": "Appalachian Trail", "sources": ATC_MAP}


def layer_terms(theme: str, name: str) -> dict | None:
    return ATC_TERMS if name == "half_mile_points" else None


def theme_about(theme: str) -> str:
    return f"The Appalachian Trail's {THEMES[theme].lower()}"


def root_description(themes: list[dict], total: int) -> str:
    return (
        f"The Appalachian National Scenic Trail, from Georgia to Maine, from the National Park "
        f"Service's layers for the trail, republished as GeoParquet and PMTiles: {total} "
        f"collections in {len(themes)} themes: the centerline, side trails, trail club sections "
        f"and the 500-foot buffer; shelters, campsites, privies, parking, vistas and bridges; "
        f"the land tracts the trail is managed through; the A.T. Communities; and the "
        f"Appalachian Trail Conservancy's official half-mile points. Added here for measuring "
        f"distances along the trail: the route (the centerline joined, ordered from Springer "
        f"Mountain to Katahdin, in official A.T. miles) and each facility's trail mile. "
        f"Otherwise columns and values unchanged, every layer in NAD83 (EPSG:4269). "
        f"Credit: {CREDIT}.")


def root_license_md(themes: list[dict]) -> str:
    return LICENSE_MD


# Planning a hike along the trail, for the root agent guide (which a reader of
# any layer gets). Keep the whole guide up to the end of this section under
# 3,500 characters: Geobox passes no more of a catalog's guide to an assistant.
HIKE_MD = f"""\
## Planning a hike

Walking distance is the difference of `trail_mile`, never a straight line.

- Nights: every day within the limit, the first from the start included. Try
  both directions; name a stretch that is too long and offer its campsites.
- Pickup: the closest `parking` by mile, before or after the last night (widen
  the range of miles if it is near an end), with its lat, lon; that walk counts
  in the last day. Parking_S: spaces (0: unknown).
- `trail_offset_m` over 500: access and mile uncertain, leave out or say so.
- Skip "GMC Caretaker Hut Shelter". Status 'Additional Shelter': White Mountains
  huts, booking to check.
- Say: flat distances, without the walk to the shelter; surveys mostly from
  2015-2017; closures, reservations and permits are not in the data, ask the
  Appalachian Trail Conservancy.

Around a start (lon, lat; here North Adams, MA), negative miles are south:

```sql
WITH r AS (SELECT mile_from a, mile_to b, ST_Transform(geometry::GEOMETRY, 'EPSG:4269', 'EPSG:5070', always_xy := true) g,
    ST_Transform(ST_Point(-73.1536, 42.6993), 'EPSG:4269', 'EPSG:5070', always_xy := true) p
  FROM read_parquet('{PUBLIC_DATA}/trail/route.parquet')),
s AS (SELECT a + ST_LineLocatePoint(g, p) * (b - a) AS m0 FROM r ORDER BY ST_Distance(g, p) LIMIT 1)
SELECT Name, round(trail_mile - m0, 2) AS miles, trail_offset_m, Status, ST_Y(geometry::GEOMETRY) AS lat, ST_X(geometry::GEOMETRY) AS lon
FROM read_parquet('{PUBLIC_DATA}/facilities/shelters.parquet'), s  -- same for campsites, parking
WHERE trail_mile - m0 BETWEEN -95 AND 95 ORDER BY trail_mile;
```"""


def root_agents_md(themes: list[dict], listing: str) -> str:
    return f"""\
The Appalachian National Scenic Trail's layers as GeoParquet, one sub-catalog per theme.

{listing}

Layout: `{PUBLIC_DATA}/<theme>/<layer>.parquet`, anonymous S3 at
`s3://{BUCKET}/appalachian-trail/` on `{S3_ENDPOINT}`. Coordinates are lon/lat
in NAD83 (EPSG:4269) for every layer: filter on `bbox` in degrees, and
transform to a projected CRS (EPSG:5070 for the eastern US) before measuring
lengths or areas. Distances along the trail: trail/route has the centerline
segments in order from Springer Mountain (seq) with mile_from and mile_to,
and every facility has trail_mile and trail_offset_m (metres from the
trail), so the distance between two shelters is the difference of their
trail_mile. The miles are official A.T. miles: the route is cut at the
Appalachian Trail Conservancy's half-mile points (trail/half_mile_points), so
they match the guidebooks; length_m is a row's length on the GIS line, which
is about 1.5% shorter. One line: ST_LineMerge(ST_Collect(list(geometry ORDER
BY seq))). The land tracts (lands/management_areas) name their owner;
the park writes PRIVATE for private individuals. Source: {PORTAL}.
Credit: {CREDIT}.

{HIKE_MD}"""


PROFILE = arcgis_catalog.CatalogProfile(
    layers=LAYERS, state="Appalachian Trail", catalog_id=CATALOG_ID, title=TITLE, terms=terms,
    theme_about=theme_about, root_description=root_description,
    root_license_md=root_license_md, root_agents_md=root_agents_md, layer_terms=layer_terms,
    region=[-84.8, 34.4, -68.5, 46.4],
    example=(-77.73, 39.325, "EPSG:4269", 0.02,
             "within about 2 km (0.02 degree) of Harpers Ferry, West Virginia (EPSG:4269)"))


if __name__ == "__main__":
    arcgis_catalog.main(PROFILE, __doc__)
