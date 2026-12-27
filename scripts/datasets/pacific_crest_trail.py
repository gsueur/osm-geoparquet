#!/usr/bin/env python3
"""
The Pacific Crest Trail's layers, from the Pacific Crest Trail Association
(PCTA), as GeoParquet and PMTiles.

  <out>/<theme>/<layer>.parquet     e.g. trail/route.parquet
  <out>/<theme>/<layer>.pmtiles
  <out>/<theme>/<layer>.png         the catalog thumbnail
  <out>/<theme>/_manifest.json      rows, sizes, sha256, titles, sources, tile settings
  <out>/<theme>/ATTRIBUTION.txt

The layers are PCTA's public ArcGIS services
(https://services5.arcgis.com/ZldHa25efPFpMmfB/ArcGIS/rest/services): its
authoritative centerline (one line from the Mexican border to the Canadian
border, with the reroutes up to 2024; CC BY 4.0), its half-mile markers (the
official PCT miles, northbound and southbound, re-created each January) and
the trail towns for resupply. pacific_crest_trail_layers.csv says which.

The markers for miles 2,656 to 2,660 (into Canada, to Manning Park) have no
geometry, nor does the centerline go past the border: the route ends at the
border, about mile 2,655.8.

PCTA renames its markers each year (PCT_Mile_Markers_2026): a new edition
under a new name fails the markers and the route until the CSV names it.

trail/route is computed here (trail_route.py): the centerline cut at each
half-mile marker, each row with mile_from and mile_to in official PCT miles
and length_m on the ellipsoid. The towns get trail_mile and trail_offset_m.

Every layer is in WGS 84 (EPSG:4326), PCTA's own CRS. Columns and values are
PCTA's, unchanged but for the trail miles.

Not published: PCTA's tenth-mile markers (the half-mile markers carry the
miles), its southbound marker layers (the half-mile markers have Mile_SoBo),
the Halfmile project's waypoints (2015 to 2020) and the yearly editions
before 2026.

Usage:
  python3 scripts/datasets/pacific_crest_trail.py upstream
  uv run --project scripts --with matplotlib python scripts/datasets/pacific_crest_trail.py build \\
      --work-dir /Volumes/T9/pct/tmp --out-dir /Volumes/T9/pct/out [--layer route]
"""

from __future__ import annotations

import sys
from functools import partial
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from datasets import arcgis_layers, trail_route  # noqa: E402

PORTAL = "https://www.pcta.org/discover-the-trail/maps/pct-data/"
PUBLISHER = "Pacific Crest Trail Association"
SERVERS = {
    "": {"url": "https://services5.arcgis.com/ZldHa25efPFpMmfB/ArcGIS/rest/services/"
                "{service}/FeatureServer/{layer}",
         "kind": "feature service", "publisher": PUBLISHER, "undated": "changes"},
}
CENTERLINE_ITEM = "https://www.arcgis.com/home/item.html?id=71882372584549e3ab6b61fb9c1a0263"
PUBLIC = "https://parquetry.geomermaids.com/pacific-crest-trail"
LAYERS_CSV = Path(__file__).with_name("pacific_crest_trail_layers.csv")
CRS = "EPSG:4326"
# The route first (the outline is built first, alone): the towns' trail
# miles are measured along it.
OUTLINE = ("trail", "route")
CREDIT = "Pacific Crest Trail Association"

THEMES = {
    "trail": "The Trail and its Mile Markers",
    "towns": "Trail Towns",
}
COLORS = {"trail": "#c0392b", "towns": "#8e44ad"}


def theme_title(theme: str) -> str:
    return f"Pacific Crest Trail: {THEMES[theme]}"


def attribution(theme: str, entries: list[dict]) -> str:
    lines = "\n".join(f"  {e['name']:<44} {e['source']['urls'][0]}" for e in entries)
    return f"""\
# Data attribution

These layers are published by the Pacific Crest Trail Association:

  Data:       {PORTAL}
  Producer:   Pacific Crest Trail Association (PCTA)

{THEMES[theme]}: each layer and the service layer it is read from:

{lines}

Terms: credit the Pacific Crest Trail Association. The centerline is
licensed CC BY 4.0 ({CENTERLINE_ITEM}); the other layers state no licence.

## What was changed here

One GeoParquet 2.0 file per layer. Columns and values are PCTA's, unchanged
but for the route (computed from the centerline and the half-mile markers)
and the trail miles added to the towns; features without a geometry are left
out (counted in _manifest.json). The geometry is 2D, in WGS 84 (EPSG:4326),
with a `bbox` column declared as the GeoParquet covering, rows sorted along a
Hilbert curve. The PMTiles archives beside them are derived for web maps.

This data is packaged and hosted by Geomermaids:
  https://geoparquet.geomermaids.com/
  contact: gsueur@geomermaids.com
"""


TRAIL = trail_route.Trail(
    crs=CRS, public=PUBLIC, start="the Mexican border at Campo, California",
    end="the Canadian border at Monument 78, Washington", miles="official PCT miles",
    markers="PCTA's half-mile markers", line_where="category = 'centerline'",
    markers_where="category = 'mile_markers'", mile_column="Mile", keep=("OBJECTID",))
FACILITIES = ("resupply",)

PROFILE = arcgis_layers.Profile(
    name="pacific-crest-trail", public=PUBLIC, layers_csv=LAYERS_CSV, servers=SERVERS,
    themes=THEMES, colors=COLORS, outline=OUTLINE, outline_crs=CRS, theme_title=theme_title,
    attribution=attribution, crs=CRS,
    derive={"route": partial(trail_route.derive_route, TRAIL),
            **{f: partial(trail_route.derive_trail_mile, TRAIL) for f in FACILITIES}})


def layers() -> list[dict]:
    return arcgis_layers.layers(PROFILE)


if __name__ == "__main__":
    arcgis_layers.main(PROFILE, __doc__)
