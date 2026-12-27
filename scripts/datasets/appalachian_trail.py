#!/usr/bin/env python3
"""
The Appalachian National Scenic Trail's layers, from the National Park
Service, as GeoParquet and PMTiles.

The layers are those of the trail's interactive web map, published by the
park (NPS APPA) with the Appalachian Trail Conservancy
(https://www.arcgis.com/home/item.html?id=9c92abd1d4f5418ba3ab1cb093a59a01):
the centerline, side trails, trail club sections and the 500-foot buffer;
shelters, campsites, privies, parking, vistas and bridges; and the land
tracts the trail is managed through. This reads each layer from its query
endpoint and writes one GeoParquet file per layer, and its PMTiles archive,
grouped by theme:

  <out>/<theme>/<layer>.parquet     e.g. facilities/shelters.parquet
  <out>/<theme>/<layer>.pmtiles
  <out>/<theme>/<layer>.png         the catalog thumbnail
  <out>/<theme>/_manifest.json      rows, sizes, sha256, titles, sources, tile settings
  <out>/<theme>/ATTRIBUTION.txt

appalachian_trail_layers.csv says which layers: one row per service layer,
its theme, the service and layer number.

Two things are computed here, for measuring distances along the trail.
trail/route is the centerline made one route: NPS's segments do not join
(35 breaks of up to 3.8 m, a stray piece, a closed loop, no order or
direction), so they are joined, ordered and drawn from Springer Mountain to
Katahdin, and cut at ATC's half-mile points (folded into the route's
sources, so a new edition rebuilds it), each row with mile_from and mile_to
in official A.T. miles and length_m on the ellipsoid. The facilities
get trail_mile (the route mile of the nearest point on the trail) and
trail_offset_m (the distance to it). A facility's miles are recomputed when
its layer is rebuilt. The route is built first (it is the outline), so a
run that rebuilds both measures against the new route.

Two more come from the Appalachian Trail Conservancy's public map
(ATC Website Map Public, https://experience.arcgis.com/experience/c218db84e3ec430db52249797f4cff43):
the A.T. Communities (towns and counties of the Conservancy's program, an
NPS layer) and the Conservancy's own half-mile points, the official A.T.
mileage from Springer Mountain (its service name carries its date,
Half_Mile_Points040726_NoM: a new edition under a new name fails the layer
until the CSV names it).

Not published: the web map's National Wilderness Preservation System layer
(a national layer of another publisher, for a reference dataset of its own)
and the facilities service's treadway layer and asset tables, which the web
map does not show.

Every layer is in NAD83 (EPSG:4269), the CRS of most of them: the server
projects the others as they are read. Columns and values are the park's,
unchanged but for the trail miles above. The land tracts name their owner; the park writes PRIVATE for
private individuals.

The fetch, the fingerprints, the parallel build and the per-layer publish
are arcgis_layers.py's, which the state datasets share; writing, tiling and
thumbnails are massgis.py's.

Usage:
  python3 scripts/datasets/appalachian_trail.py upstream
  uv run --project scripts --with matplotlib python scripts/datasets/appalachian_trail.py build \\
      --work-dir /Volumes/T9/at/tmp --out-dir /Volumes/T9/at/out [--layer shelters]
"""

from __future__ import annotations

import sys
from functools import partial
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from datasets import arcgis_layers, trail_route  # noqa: E402

PORTAL = "https://www.arcgis.com/home/item.html?id=9c92abd1d4f5418ba3ab1cb093a59a01"
PUBLISHER = "National Park Service, Appalachian National Scenic Trail"

SERVERS = {
    "": {"url": "https://services1.arcgis.com/fBc8EJBxQRMcHlei/arcgis/rest/services/"
                "{service}/FeatureServer/{layer}",
         "kind": "feature service", "publisher": PUBLISHER, "undated": "changes"},
    # The Appalachian Trail Conservancy's own organisation: its official
    # half-mile points (the layers of its public map, ATC Website Map Public).
    "atc": {"url": "https://services9.arcgis.com/Nb3RpWJ36xRlYQj2/arcgis/rest/services/"
                   "{service}/FeatureServer/{layer}",
            "kind": "feature service", "publisher": "Appalachian Trail Conservancy",
            "undated": "changes"},
}
ATC_MAP = "https://experience.arcgis.com/experience/c218db84e3ec430db52249797f4cff43"
ATC_POINTS_ITEM = "https://www.arcgis.com/home/item.html?id=4a8ac7d1aad947feb0775b8530af3959"
PUBLIC = "https://parquetry.geomermaids.com/appalachian-trail"
LAYERS_CSV = Path(__file__).with_name("appalachian_trail_layers.csv")
CRS = "EPSG:4269"
# The route first (the outline is built first, alone): the facilities' trail
# miles are measured along it.
OUTLINE = ("trail", "route")
CREDIT = "National Park Service, Appalachian National Scenic Trail, and the Appalachian Trail Conservancy"

THEMES = {
    "trail": "The Trail, Side Trails and Club Sections",
    "facilities": "Shelters, Campsites and Other Facilities",
    "lands": "Trail Lands",
    "communities": "A.T. Communities",
}
COLORS = {"trail": "#c0392b", "facilities": "#d35400", "lands": "#3f8a4a",
          "communities": "#8e44ad"}


def theme_title(theme: str) -> str:
    return f"Appalachian Trail: {THEMES[theme]}"


def attribution(theme: str, entries: list[dict]) -> str:
    lines = "\n".join(f"  {e['name']:<44} {e['source']['urls'][0]}" for e in entries)
    return f"""\
# Data attribution

These layers are published by the National Park Service's Appalachian
National Scenic Trail with the Appalachian Trail Conservancy:

  Web map:    {PORTAL}
  Producers:  NPS Appalachian National Scenic Trail (APPA), Appalachian
              Trail Conservancy

{THEMES[theme]}: each layer and the service layer it is read from:

{lines}

Terms: credit {CREDIT}. The National Park Service provides the data as is,
without warranty, for general reference: it is not a legal document.

## What was changed here

One GeoParquet 2.0 file per layer. Columns and values are the park's,
unchanged; features without a geometry are left out (counted in
_manifest.json). The geometry is 2D, in NAD83 (EPSG:4269), the server
projecting the layers published in another CRS, with a `bbox` column
declared as the GeoParquet covering, rows sorted along a Hilbert curve. The
PMTiles archives beside them are derived for web maps, in lon/lat.

This data is packaged and hosted by Geomermaids:
  https://geoparquet.geomermaids.com/
  contact: gsueur@geomermaids.com
"""


# ---------- the route and trail miles (trail_route.py) ----------

TRAIL = trail_route.Trail(
    crs=CRS, public=PUBLIC, start="Springer Mountain, Georgia", end="Katahdin, Maine",
    miles="official A.T. miles", markers="ATC's half-mile points",
    line_where="category = 'centerline'", markers_where="category = 'half_mile_points'",
    mile_column="Measure", keep=("OBJECTID", "Trail_Club"))
FACILITIES = ("shelters", "campsites", "privies", "parking", "vistas", "bridges")


PROFILE = arcgis_layers.Profile(
    name="appalachian-trail", public=PUBLIC, layers_csv=LAYERS_CSV, servers=SERVERS,
    themes=THEMES, colors=COLORS, outline=OUTLINE, outline_crs=CRS, theme_title=theme_title,
    attribution=attribution, crs=CRS,
    derive={"route": partial(trail_route.derive_route, TRAIL),
            **{f: partial(trail_route.derive_trail_mile, TRAIL) for f in FACILITIES}})


def layers() -> list[dict]:
    return arcgis_layers.layers(PROFILE)


if __name__ == "__main__":
    arcgis_layers.main(PROFILE, __doc__)
