#!/usr/bin/env python3
"""
Rhode Island's statewide vector layers, from RIGIS, as GeoParquet and PMTiles.

RIGIS, the Rhode Island Geographic Information System (https://www.rigis.org),
is the state's GIS consortium, its data hosted by the University of Rhode
Island's Environmental Data Center. Its hub lists the layers the state's
agencies and their partners publish as ArcGIS services: the E-911 address
points, roads, driveways and hydrants, the municipal zoning and land use,
RIDEM's conservation lands, wetlands, soils and groundwater, the Coastal
Resources Management Council's coastal features, the storm surge and sea
level rise layers, RIPTA's bus routes and stops, the bedrock and glacial
geology, the historic sites and stone walls, the schools, libraries and
hospitals and others. This reads each layer from its query endpoint and
writes one GeoParquet file per layer, and its PMTiles archive, grouped by
theme:

  <out>/<theme>/<layer>.parquet     e.g. addresses/e911_address_points.parquet
  <out>/<theme>/<layer>.pmtiles
  <out>/<theme>/<layer>.png         the catalog thumbnail
  <out>/<theme>/_manifest.json      rows, sizes, sha256, titles, sources, tile settings
  <out>/<theme>/ATTRIBUTION.txt

ri_layers.csv says which layers: one row per layer, its theme, its server
(a key of SERVERS), the service and layer number.

Not published: copies of national datasets published elsewhere (Census,
including the state legislative districts, NWI, the Watershed Boundary
Dataset, NOAA's shoreline, NGS benchmarks), statewide building footprints
(USA Structures covers them, as for Vermont, New York and Oregon), the 1 to
10 ft contours (3DEP's lidar covers them), older editions (land use and
land cover before 2020, the earlier eelgrass surveys, the 2016 precincts),
the 2010-2014 broadband programme's layers, imagery tile services, map sheet
indexes and three local layers. PLAN-ri-layers.csv, outside the
repository, kept the reasons.

Every layer is in NAD83 / Rhode Island, US survey feet (EPSG:3438), most
RIGIS layers' CRS: the server projects the others as they are read.
Columns and values are the producers', unchanged.

The fetch, the fingerprints, the parallel build and the per-layer publish
are arcgis_layers.py's, which maine.py, nh.py, ny.py, ca.py, wa.py,
oregon.py and vt.py share; writing, tiling and thumbnails are massgis.py's.

Usage:
  python3 scripts/datasets/ri.py upstream
  uv run --project scripts --with matplotlib python scripts/datasets/ri.py build \\
      --work-dir /Volumes/T9/ri/tmp --out-dir /Volumes/T9/ri/out [--layer zoning]
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from datasets import arcgis_layers  # noqa: E402

PORTAL = "https://www.rigis.org"

# Where a CSV row's layer is read: its `server` column. A layer without edit
# dates is rebuilt when its count, highest object id or fields move.
SERVERS = {
    '': {"url": "https://services2.arcgis.com/S8zZg9pg23JUEexQ/arcgis/rest/services/"
                "{service}/FeatureServer/{layer}",
         "kind": "feature service", "undated": "changes",
         "publisher": "RIGIS (the University of Rhode Island's Environmental Data Center)"},
}
PUBLIC = "https://parquetry.geomermaids.com/ri"
LAYERS_CSV = Path(__file__).with_name("ri_layers.csv")
CRS = "EPSG:3438"
OUTLINE = ("boundaries", "state_boundary")
CREDIT = "RIGIS and the producer each layer names"

THEMES = {
    "boundaries": "Boundaries, Districts and Zoning",
    "addresses": "E-911 Addresses, Roads and Emergency Services",
    "transport": "Transportation",
    "water": "Water, Wetlands and Groundwater",
    "coast": "Coast and Narragansett Bay",
    "hazards": "Flooding, Storm Surge and Sea Level Rise",
    "natural_heritage": "Habitat and Natural Communities",
    "land": "Land Use, Land Cover and Forests",
    "recreation": "Conservation Lands and Recreation",
    "geology_soils": "Geology and Soils",
    "infrastructure": "Utilities, Energy and Waste",
    "historic": "Historic and Cultural Sites",
    "community": "Communities and Facilities",
}
COLORS = {
    "boundaries": "#8e44ad", "addresses": "#7f6a4f", "transport": "#d35400",
    "water": "#2f7fc1", "coast": "#16a085", "hazards": "#c0392b",
    "natural_heritage": "#3f8a4a", "land": "#6a8e23", "recreation": "#27ae60",
    "geology_soils": "#9a6b3a", "infrastructure": "#c79a00", "historic": "#7b3f61",
    "community": "#b03a2e",
}


def theme_title(theme: str) -> str:
    return f"Rhode Island: {THEMES[theme]}"


def attribution(theme: str, entries: list[dict]) -> str:
    lines = "\n".join(f"  {e['name']:<44} {e['source']['urls'][0]}" for e in entries)
    return f"""\
# Data attribution

These layers are published through RIGIS, the Rhode Island Geographic
Information System, whose data the University of Rhode Island's
Environmental Data Center hosts:

  Hub:        {PORTAL}
  Producers:  the agency or partner each layer names (the E-911 Uniform
              Emergency Telephone System, the Department of Environmental
              Management, the Coastal Resources Management Council, the
              Division of Statewide Planning, RIDOT, RIPTA, the Department
              of Health, the Environmental Data Center and others)

{THEMES[theme]}: each layer and the service layer it is read from (the
producer for each one is in _manifest.json):

{lines}

Terms (the RIGIS licence agreement): the producers, the RIGIS consortium,
the State of Rhode Island and the University of Rhode Island provide these
layers as is, without warranty, and are not liable for any loss or damage
from their use. Acknowledge both RIGIS and the layer's producer in anything
derived from it. The E-911 layers are maintained for the state's E-911
mapping, not for other purposes.

## What was changed here

One GeoParquet 2.0 file per layer. Columns and values are the producers',
unchanged; features without a geometry are left out (counted in
_manifest.json). The geometry is 2D, in NAD83 / Rhode Island, US survey
feet (EPSG:3438), the server projecting the layers published in another
CRS, with a `bbox` column declared as the GeoParquet covering, rows sorted
along a Hilbert curve. The PMTiles archives beside them are derived for
web maps, in lon/lat.

This data is packaged and hosted by Geomermaids:
  https://geoparquet.geomermaids.com/
  contact: gsueur@geomermaids.com
"""


PROFILE = arcgis_layers.Profile(
    name="ri", public=PUBLIC, layers_csv=LAYERS_CSV, servers=SERVERS, themes=THEMES,
    colors=COLORS, outline=OUTLINE, outline_crs=CRS, theme_title=theme_title,
    attribution=attribution, crs=CRS)


def layers() -> list[dict]:
    return arcgis_layers.layers(PROFILE)


if __name__ == "__main__":
    arcgis_layers.main(PROFILE, __doc__)
