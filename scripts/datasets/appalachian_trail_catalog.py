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
from datasets.appalachian_trail import CREDIT, PORTAL, PROFILE as LAYERS, THEMES  # noqa: E402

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


def theme_about(theme: str) -> str:
    return f"The Appalachian Trail's {THEMES[theme].lower()}"


def root_description(themes: list[dict], total: int) -> str:
    return (
        f"The Appalachian National Scenic Trail, from Georgia to Maine, from the National Park "
        f"Service's layers for the trail, republished as GeoParquet and PMTiles: {total} "
        f"collections in {len(themes)} themes: the centerline, side trails, trail club sections "
        f"and the 500-foot buffer; shelters, campsites, privies, parking, vistas and bridges; "
        f"and the land tracts the trail is managed through. Added here for measuring "
        f"distances along the trail: the route (the centerline joined, ordered from Springer "
        f"Mountain to Katahdin, with miles) and each facility's trail mile. Otherwise columns "
        f"and values unchanged, every layer in NAD83 (EPSG:4269). Credit: {CREDIT}.")


def root_license_md(themes: list[dict]) -> str:
    return LICENSE_MD


# Planning a hike along the trail, for the root agent guide (which a reader of
# any layer gets).
HIKE_MD = f"""\
## Planning a hike

Never use the straight line between two places as a walking distance: subtract
their `trail_mile`. North is the larger mile. This query lists the shelters,
campsites and parking areas around a start point, in trail order. Change the
start (lon, lat where the hike meets the trail; here North Adams,
Massachusetts) and the range of miles in the last `WHERE`.

```sql
WITH start AS (     -- trail mile of the point of the route closest to the start
  SELECT mile_from + ST_LineLocatePoint(g, p) * (mile_to - mile_from) AS m0
  FROM (SELECT mile_from, mile_to,
               ST_Transform(geometry::GEOMETRY, 'EPSG:4269', 'EPSG:5070', always_xy := true) AS g,
               ST_Transform(ST_Point(-73.1536, 42.6993), 'EPSG:4269', 'EPSG:5070', always_xy := true) AS p
        FROM read_parquet('{PUBLIC_DATA}/trail/route.parquet'))
  ORDER BY ST_Distance(g, p) LIMIT 1),
place AS (
  SELECT 'shelter' AS kind, Name AS name, Status AS status, NULL::DOUBLE AS spaces,
         trail_mile, trail_offset_m, geometry::GEOMETRY AS g
  FROM read_parquet('{PUBLIC_DATA}/facilities/shelters.parquet')
  UNION ALL
  SELECT 'campsite', Name, Status, NULL, trail_mile, trail_offset_m, geometry::GEOMETRY
  FROM read_parquet('{PUBLIC_DATA}/facilities/campsites.parquet')
  UNION ALL
  SELECT 'parking', Name, Status, Parking_S, trail_mile, trail_offset_m, geometry::GEOMETRY
  FROM read_parquet('{PUBLIC_DATA}/facilities/parking.parquet'))
SELECT kind, name, round(trail_mile - m0, 2) AS miles_north_of_start, trail_mile, trail_offset_m,
       status, spaces, round(ST_Y(ST_Centroid(g)), 5) AS lat, round(ST_X(ST_Centroid(g)), 5) AS lon
FROM place, start
WHERE trail_mile - m0 BETWEEN -95 AND 95   -- negative is south
ORDER BY trail_mile;
```

Reading the answer:

- **Nights:** pick shelters so that each day, the first one from the start
  included, is within the hiker's limit. Try both directions. When a stretch
  between two shelters is too long, say which one and how long it is, and offer
  the campsites on it.
- **Getting picked up:** the closest `parking` row by mile, before or after the
  last night. Give its name, its distance along the trail and its lat, lon.
  That walk counts in the last day's miles. When the last night is near the end
  of the range of miles, widen the range first: the closest one may be past it.
  `spaces` is the number of parking spaces recorded (0 or empty: not known).
- **`trail_offset_m`** is a straight line to the trail, not the walk. Above
  about 500, the data does not say how to walk there nor where the path leaves
  the trail, so its mile can be wrong by a mile or two (Upper Goose Pond Cabin,
  for example): leave it out, or say that the access is to be checked.
- **Not every row of `shelters` is open to anyone who walks in.** Leave out
  "GMC Caretaker Hut Shelter" (Stratton Mountain), named as a caretaker's
  hut. The 8 with `status` 'Additional Shelter' are the huts of the White
  Mountains: tell the hiker to check booking and price with the operator.
- **Limits to state:** distances are flat (no climbs) and leave out the walk to
  the shelter. The whole route is about 1.5% shorter than the official length;
  the gap on one day's walk is not known. The facilities come
  from surveys made mostly in 2015-2017. The data does not say whether a
  shelter, a campsite, a road or a parking area is open, in winter for
  instance, nor which need a reservation or a permit: send the hiker to the
  Appalachian Trail Conservancy or the local trail club."""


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
trail_mile. One line: ST_LineMerge(ST_Collect(list(geometry ORDER BY seq))).
The GIS line is about 1.5% shorter than the trail's official length. The land tracts (lands/management_areas) name their owner;
the park writes PRIVATE for private individuals. Source: {PORTAL}.
Credit: {CREDIT}.

{HIKE_MD}"""


PROFILE = arcgis_catalog.CatalogProfile(
    layers=LAYERS, state="Appalachian Trail", catalog_id=CATALOG_ID, title=TITLE, terms=terms,
    theme_about=theme_about, root_description=root_description,
    root_license_md=root_license_md, root_agents_md=root_agents_md,
    region=[-84.8, 34.4, -68.5, 46.4],
    example=(-77.73, 39.325, "EPSG:4269", 0.02,
             "within about 2 km (0.02 degree) of Harpers Ferry, West Virginia (EPSG:4269)"))


if __name__ == "__main__":
    arcgis_catalog.main(PROFILE, __doc__)
