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

Not published: the web map's National Wilderness Preservation System layer
(a national layer of another publisher, for a reference dataset of its own)
and the facilities service's treadway layer and asset tables, which the web
map does not show.

Every layer is in NAD83 (EPSG:4269), the CRS of most of them: the server
projects the others as they are read. Columns and values are the park's,
unchanged. The land tracts name their owner; the park writes PRIVATE for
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
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from datasets import arcgis_layers  # noqa: E402

PORTAL = "https://www.arcgis.com/home/item.html?id=9c92abd1d4f5418ba3ab1cb093a59a01"
PUBLISHER = "National Park Service, Appalachian National Scenic Trail"

SERVERS = {
    "": {"url": "https://services1.arcgis.com/fBc8EJBxQRMcHlei/arcgis/rest/services/"
                "{service}/FeatureServer/{layer}",
         "kind": "feature service", "publisher": PUBLISHER, "undated": "changes"},
}
PUBLIC = "https://parquetry.geomermaids.com/appalachian-trail"
LAYERS_CSV = Path(__file__).with_name("appalachian_trail_layers.csv")
CRS = "EPSG:4269"
OUTLINE = ("trail", "buffer_500ft")
CREDIT = "National Park Service, Appalachian National Scenic Trail, and the Appalachian Trail Conservancy"

THEMES = {
    "trail": "The Trail, Side Trails and Club Sections",
    "facilities": "Shelters, Campsites and Other Facilities",
    "lands": "Trail Lands",
}
COLORS = {"trail": "#c0392b", "facilities": "#d35400", "lands": "#3f8a4a"}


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


PROFILE = arcgis_layers.Profile(
    name="appalachian-trail", public=PUBLIC, layers_csv=LAYERS_CSV, servers=SERVERS,
    themes=THEMES, colors=COLORS, outline=OUTLINE, outline_crs=CRS, theme_title=theme_title,
    attribution=attribution, crs=CRS)


def layers() -> list[dict]:
    return arcgis_layers.layers(PROFILE)


if __name__ == "__main__":
    arcgis_layers.main(PROFILE, __doc__)
