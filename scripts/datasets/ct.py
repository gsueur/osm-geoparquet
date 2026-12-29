#!/usr/bin/env python3
"""
Connecticut's statewide vector layers, from the CT Geodata Portal, as
GeoParquet and PMTiles.

The CT Geodata Portal (https://geodata.ct.gov) lists the layers the state's
agencies publish as ArcGIS services: the Department of Energy and
Environmental Protection's (DEEP) water, coast, habitat, geology and open
space layers, the Department of Transportation's (CTDOT) roads, transit,
speed limits and drainage network, and the CT GIS Office's statewide parcels
with their assessor (CAMA) records, boundaries and broadband data. This reads
each layer from its query endpoint and writes one GeoParquet file per layer,
and its PMTiles archive, grouped by theme:

  <out>/<theme>/<layer>.parquet     e.g. cadastre/parcels.parquet
  <out>/<theme>/<layer>.pmtiles
  <out>/<theme>/<layer>.png         the catalog thumbnail
  <out>/<theme>/_manifest.json      rows, sizes, sha256, titles, sources, tile settings
  <out>/<theme>/ATTRIBUTION.txt

ct_layers.csv says which layers: one row per layer, its theme, its server
(a key of SERVERS), the service and layer number.

The parcels and the protected open space parcels leave out the owner names
and mailing addresses (DROP_COLUMNS), as for Vermont and New York.

Not published: UConn's crash repository extracts (78 overlapping person and
vehicle subsets), CTDOT's basemap map service, copies of national datasets
published elsewhere (Census districts and ACS figures, NWI, the Watershed
Boundary Dataset, the USGS quad index), building footprints and impervious
surfaces (USA Structures covers the buildings), the 1 to 5 ft contours and
steep slopes (3DEP's lidar covers them), older editions (305(b) and impaired
waters before 2024, environmental justice before 2025, eelgrass before 2017,
broadband before 2026, the 2009 and 2023 to 2025 parcel snapshots), boundary
lines of polygon layers kept, and the historic resources and districts,
licensed CC BY-NC-ND 4.0. PLAN-ct-layers.csv, outside the repository, kept
the reasons.

Every layer is in NAD83(2011) / Connecticut, US survey feet (EPSG:6434), the
CT GIS Office's and CTDOT's CRS: the server projects the others (DEEP's
EPSG:2234 among them) as they are read. Columns and values are the agencies',
unchanged but for the owner columns.

The fetch, the fingerprints, the parallel build and the per-layer publish
are arcgis_layers.py's, which the other states share; writing, tiling and
thumbnails are massgis.py's.

Usage:
  python3 scripts/datasets/ct.py upstream
  uv run --project scripts --with matplotlib python scripts/datasets/ct.py build \\
      --work-dir /Volumes/T9/ct/tmp --out-dir /Volumes/T9/ct/out [--layer parcels]
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from datasets import arcgis_layers  # noqa: E402

PORTAL = "https://geodata.ct.gov"

# Where a CSV row's layer is read: its `server` column. A layer without edit
# dates is rebuilt when its count, highest object id or fields move.
SERVERS = {
    '': {"url": "https://services3.arcgis.com/3FL1kr7L4LvwA2Kb/arcgis/rest/services/"
                "{service}/FeatureServer/{layer}",
         "kind": "feature service", "undated": "changes",
         "publisher": "the State of Connecticut (CT GIS Office, Office of Policy and Management)"},
    'deep': {"url": "https://services1.arcgis.com/FjPcSmEFuDYlIdKC/arcgis/rest/services/"
                    "{service}/FeatureServer/{layer}",
             "kind": "feature service", "undated": "changes",
             "publisher": "the Connecticut Department of Energy and Environmental Protection"},
    'dot': {"url": "https://services1.arcgis.com/FCaUeJ5SOVtImake/arcgis/rest/services/"
                   "{service}/FeatureServer/{layer}",
            "kind": "feature service", "undated": "changes",
            "publisher": "the Connecticut Department of Transportation"},
}
PUBLIC = "https://parquetry.geomermaids.com/ct"
LAYERS_CSV = Path(__file__).with_name("ct_layers.csv")
CRS = "EPSG:6434"
OUTLINE = ("boundaries", "state_boundary")
CREDIT = "the State of Connecticut and the agency each layer names (DEEP, CTDOT, the CT GIS Office)"

OWNER_COLUMNS = ("Owner", "Co_Owner", "Mailing_Address", "Mailing_City", "Mailing_State",
                 "Mailing_Zip")
DROP_COLUMNS = {"parcels": OWNER_COLUMNS, "protected_open_space_parcels": OWNER_COLUMNS}

THEMES = {
    "boundaries": "Boundaries",
    "cadastre": "Parcels and Assessor Records",
    "transport": "Roads, Transit and Highway Assets",
    "water": "Water, Watersheds and Water Quality",
    "coast": "Coast and Long Island Sound",
    "hazards": "Hurricanes and Erosion",
    "natural_heritage": "Habitat and Wildlife",
    "recreation": "Open Space, Trails and Boat Launches",
    "geology_soils": "Geology and Soils",
    "infrastructure": "Drainage, Sewers and Regulated Sites",
    "community": "Communities, Environmental Justice and Housing",
    "broadband": "Broadband Availability and Adoption",
}
COLORS = {
    "boundaries": "#8e44ad", "cadastre": "#7f6a4f", "transport": "#d35400",
    "water": "#2f7fc1", "coast": "#16a085", "hazards": "#c0392b",
    "natural_heritage": "#3f8a4a", "recreation": "#27ae60", "geology_soils": "#9a6b3a",
    "infrastructure": "#c79a00", "community": "#b03a2e", "broadband": "#2c6e8f",
}


def theme_title(theme: str) -> str:
    return f"Connecticut: {THEMES[theme]}"


def attribution(theme: str, entries: list[dict]) -> str:
    lines = "\n".join(f"  {e['name']:<44} {e['source']['urls'][0]}" for e in entries)
    return f"""\
# Data attribution

These layers are published by the State of Connecticut's agencies and listed
on the CT Geodata Portal:

  Portal:     {PORTAL}
  Producers:  the Department of Energy and Environmental Protection (DEEP),
              the Department of Transportation (CTDOT) and the CT GIS Office
              (Office of Policy and Management), with the municipalities'
              assessors for the parcels

{THEMES[theme]}: each layer and the service layer it is read from (the
producer for each one is in _manifest.json):

{lines}

Terms: most layers are dedicated to the public domain (CC0 1.0) by their
publisher. The others state no licence, only their publisher's disclaimer:
CTDOT's layers are for information, not engineering or legal use, and DEEP
does not guarantee that its data is complete or free of error. The soils are
the USDA NRCS's SSURGO, public domain. Credit {CREDIT}.

## What was changed here

One GeoParquet 2.0 file per layer. Columns and values are the agencies',
unchanged, but for the parcels' owner names and mailing addresses, left out
(Owner, Co_Owner, Mailing_*). Features without a geometry are left out
(counted in _manifest.json). The geometry is 2D, in NAD83(2011) /
Connecticut, US survey feet (EPSG:6434), the server projecting the layers
published in another CRS, with a `bbox` column declared as the GeoParquet
covering, rows sorted along a Hilbert curve. The PMTiles archives beside
them are derived for web maps, in lon/lat.

This data is packaged and hosted by Geomermaids:
  https://geoparquet.geomermaids.com/
  contact: gsueur@geomermaids.com
"""


PROFILE = arcgis_layers.Profile(
    name="ct", public=PUBLIC, layers_csv=LAYERS_CSV, servers=SERVERS, themes=THEMES,
    colors=COLORS, outline=OUTLINE, outline_crs=CRS, theme_title=theme_title,
    attribution=attribution, crs=CRS, drop_columns=DROP_COLUMNS)


def layers() -> list[dict]:
    return arcgis_layers.layers(PROFILE)


if __name__ == "__main__":
    arcgis_layers.main(PROFILE, __doc__)
