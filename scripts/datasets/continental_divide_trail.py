#!/usr/bin/env python3
"""
The Continental Divide National Scenic Trail's layers, from the Continental
Divide Trail Coalition (CDTC), as GeoParquet and PMTiles.

  <out>/<theme>/<layer>.parquet     e.g. trail/route.parquet
  <out>/<theme>/<layer>.pmtiles
  <out>/<theme>/<layer>.png         the catalog thumbnail
  <out>/<theme>/_manifest.json      rows, sizes, sha256, titles, sources, tile settings
  <out>/<theme>/ATTRIBUTION.txt

The layers are CDTC's public ArcGIS services
(https://services8.arcgis.com/WyuHwdftppQLa5KO/arcgis/rest/services): the
trail's sections (the 2026 edition: the primary route from the Mexican border
at Crazy Cook to Waterton Lake, with the Tonahutu Creek and Chief Mountain
alternates; CC BY), its half-mile markers (the official CDT miles, the
alternates numbered from 0 on their own; CC BY), and for hikers: parking,
trailheads, access points and mail drops, campgrounds and campsites, the
backcountry campsites of Rocky Mountain, Yellowstone and Glacier national
parks (folded into one file, `category` the park), water caches, gateway
communities and post offices. continental_divide_trail_layers.csv says which.

trail/route is computed here (trail_route.py) from the primary route only
(CDT_Label 'CDT Primary Route', and the markers labelled so): its sections
joined, ordered from Crazy Cook and cut at each half-mile marker, each row
with mile_from and mile_to in official CDT miles and length_m on the
ellipsoid. The facilities and towns get trail_mile and trail_offset_m,
measured along the primary route (a facility on an alternate is as far from
it as its offset says).

CDTC's services are in a custom transverse Mercator (no WKID): the server
projects them to WGS 84 (EPSG:4326), every layer's CRS here. Columns and
values are CDTC's, unchanged but for the trail miles.

CDTC dates the sections' service (2026_CDT_Trail_Sections_view): a new
edition under a new name fails the sections and the route until the CSV
names it.

Usage:
  python3 scripts/datasets/continental_divide_trail.py upstream
  uv run --project scripts --with matplotlib python scripts/datasets/continental_divide_trail.py build \\
      --work-dir /Volumes/T9/cdt/tmp --out-dir /Volumes/T9/cdt/out [--layer route]
"""

from __future__ import annotations

import sys
from functools import partial
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from datasets import arcgis_layers, trail_route  # noqa: E402

PORTAL = "https://cdtcoalition.org/explore-the-trail/maps-and-data/"
PUBLISHER = "Continental Divide Trail Coalition"
SERVERS = {
    "": {"url": "https://services8.arcgis.com/WyuHwdftppQLa5KO/arcgis/rest/services/"
                "{service}/FeatureServer/{layer}",
         "kind": "feature service", "publisher": PUBLISHER, "undated": "changes"},
}
SECTIONS_ITEM = "https://www.arcgis.com/home/item.html?id=485d7f4bf080409387994d76ff44ed98"
MARKERS_ITEM = "https://www.arcgis.com/home/item.html?id=330ea54736d645d19cf4ac149eb9e11f"
PUBLIC = "https://parquetry.geomermaids.com/continental-divide-trail"
LAYERS_CSV = Path(__file__).with_name("continental_divide_trail_layers.csv")
CRS = "EPSG:4326"
# The route first (the outline is built first, alone): the facilities' trail
# miles are measured along it.
OUTLINE = ("trail", "route")
CREDIT = "Continental Divide Trail Coalition"

THEMES = {
    "trail": "The Trail, its Sections and Mile Markers",
    "facilities": "Trailheads, Camping and Water",
    "towns": "Gateway Communities and Post Offices",
}
COLORS = {"trail": "#c0392b", "facilities": "#d35400", "towns": "#8e44ad"}


def theme_title(theme: str) -> str:
    return f"Continental Divide Trail: {THEMES[theme]}"


def attribution(theme: str, entries: list[dict]) -> str:
    lines = "\n".join(f"  {e['name']:<44} {e['source']['urls'][0]}" for e in entries)
    return f"""\
# Data attribution

These layers are published by the Continental Divide Trail Coalition:

  Data:       {PORTAL}
  Producer:   Continental Divide Trail Coalition (CDTC)

{THEMES[theme]}: each layer and the service layer it is read from:

{lines}

Terms: credit the Continental Divide Trail Coalition. The sections and the
mile markers are marked CC BY by CDTC ({SECTIONS_ITEM}, {MARKERS_ITEM}); the
other layers state no licence.

## What was changed here

One GeoParquet 2.0 file per layer; the national parks' backcountry campsites
folded into one, `category` naming the park. Columns and values are CDTC's,
unchanged but for the route (computed from the primary route's sections and
markers) and the trail miles added to the facilities and towns; features
without a geometry are left out (counted in _manifest.json). The geometry is
2D, in WGS 84 (EPSG:4326), the server projecting from CDTC's transverse
Mercator, with a `bbox` column declared as the GeoParquet covering, rows
sorted along a Hilbert curve. The PMTiles archives beside them are derived
for web maps.

This data is packaged and hosted by Geomermaids:
  https://geoparquet.geomermaids.com/
  contact: gsueur@geomermaids.com
"""


TRAIL = trail_route.Trail(
    crs=CRS, public=PUBLIC, start="the Mexican border at Crazy Cook, New Mexico",
    end="the Canadian border at Waterton Lake, Montana", miles="official CDT miles",
    markers="CDTC's half-mile markers",
    line_where="category = 'sections' AND \"CDT_Label\" = 'CDT Primary Route'",
    markers_where="category = 'mile_markers' AND \"Label\" = 'CDT Primary Route'",
    mile_column="MileText", keep=("OBJECTID", "Section_Number"))
FACILITIES = ("parking", "trailheads", "camping", "park_campsites", "water_caches",
              "gateway_communities", "post_offices")

PROFILE = arcgis_layers.Profile(
    name="continental-divide-trail", public=PUBLIC, layers_csv=LAYERS_CSV, servers=SERVERS,
    themes=THEMES, colors=COLORS, outline=OUTLINE, outline_crs=CRS, theme_title=theme_title,
    attribution=attribution, crs=CRS,
    derive={"route": partial(trail_route.derive_route, TRAIL),
            **{f: partial(trail_route.derive_trail_mile, TRAIL) for f in FACILITIES}})


def layers() -> list[dict]:
    return arcgis_layers.layers(PROFILE)


if __name__ == "__main__":
    arcgis_layers.main(PROFILE, __doc__)
