# OSM → GeoParquet

Pipeline that turns OpenStreetMap PBF extracts into cloud-native GeoParquet 2.0 files, partitioned by country, admin region (state / province), and theme.

Status: exploratory MVP.

## Query the hosted data

The data is published at `https://parquetry.geomermaids.com/osm/latest/country=<CC>/state=<ISO>/<theme>.parquet`. No download required — query straight from DuckDB:

```sql
INSTALL httpfs; LOAD httpfs;
INSTALL spatial; LOAD spatial;

SELECT building, COUNT(*)
FROM read_parquet('https://parquetry.geomermaids.com/osm/latest/country=US/state=US-RI/buildings.parquet')
GROUP BY 1 ORDER BY 2 DESC LIMIT 5;
```

Column projection, bbox filtering, and row-group pruning all work via HTTP range requests against Cloudflare's edge. See `https://parquetry.geomermaids.com/osm/snapshots.json` for what is available. `latest/` follows the nightly build, and the first build of each month is also kept for 12 months under `osm/<YYYY-MM-DD>/`, immutable.

Data © OpenStreetMap contributors, available under the [ODbL 1.0](https://opendatacommons.org/licenses/odbl/1-0/). See `https://parquetry.geomermaids.com/osm/ATTRIBUTION.txt` for redistribution terms.

The bucket holds several datasets, each self-contained under its own prefix (`osm/`, `gmwid/`, `gaul/`, `clc/`, `nfhl/`, `geoconnex/`, `census/`), so each can be registered with Portolan on its own. URLs published before that move still resolve: the Workers serve the old bucket-root layout indefinitely.

### Portolan catalog

The data is described by a [Portolan](https://github.com/portolan-sdi/portolan-spec) (STAC) catalog: one partitioned collection per theme, with column docs, extents, row counts, and a `partition:glob` that reads every region at once through the anonymous S3 endpoint `s3.geomermaids.com`. It is metadata only and copies no data.

`https://parquetry.geomermaids.com/osm/catalog/catalog.json` reads `latest/`, so it always describes current data, and it is rebuilt nightly.

Each collection lists its regions as STAC assets (`data-<iso>`, `application/vnd.apache.parquet`) as well as through `partition:glob`, so STAC clients can reach the files directly.

`publish.py` finalize regenerates it from the region manifests (`scripts/catalog.py`) after the completeness gate. See `catalog/CONFORMANCE.md` for what is validated where.

### catalog.geomermaids.com

One front door for every dataset catalog: a root catalog with a child link to each dataset catalog on parquetry (by absolute URL, nothing copied), and portolan-browser over it. `scripts/catalog_root.py` renders the root (rerun it when a dataset is added); `catalog-site/build.sh` builds the browser at a pinned commit and the root into `catalog-site/public/`, which is not committed. Deploy: `bash catalog-site/build.sh && (cd catalog-site && npm ci && cf deploy)`.

### The dataset index

`https://parquetry.geomermaids.com/index/` lists every dataset of those catalogs, one row each: `datasets.parquet` (what it is, the place it covers, its columns, its file, its guide), `parts.parquet` (the files of the datasets split by county, state or country) and `datasets.json` (both, for programs that do not read Parquet). `scripts/catalog_index.py` builds it from the published catalogs, and the `catalog-index` workflow reruns it after every publish. A new `dataset-*` workflow must be added to that workflow's list, and a new catalog to `COVERS` in the script; the build and CI fail until they are. Try a search with `python scripts/catalog_index.py search out/index "flood zones los angeles"`.

### Status page

`https://catalog.geomermaids.com/status/` shows every publishing workflow: its last 10 runs, its last success, when its data last changed, and the layers that failed in its last run with how many runs in a row each has failed. The page (`catalog-site/status/`) reads `https://parquetry.geomermaids.com/status/status.json` when it opens. `scripts/status.py` builds that file from the GitHub API, each dataset's `_files/<name>.json` and the `_status/<name>.json` the ArcGIS builder publishes. The `status` workflow reruns it after every publish and hourly. It also keeps one GitHub issue (label `catalog-health`) per workflow that has failed 3 runs in a row, and closes it on the next green run. Like `catalog-index`, it must list every `dataset-*` workflow; `catalog_index.py check` fails until it does.

In the ArcGIS builder, a layer that has failed 3 runs in a row goes into **quarantine**, counted from the published `_status/<name>.json`, so nothing needs editing by hand. Each run then asks it once: 2 attempts a request and no smaller pages. Its failure is reported but kept out of `failed.json` and the unreachable list, so the run stays green, and it leaves quarantine the first run it answers again. The upstream check reports it as `in quarantine`, which still starts the build, so its streak and latest error stay current. A quarantined layer whose error says it is gone upstream (404, invalid URL, no such service) is listed on the status page as **to retire**, with the files to delete. Removing its CSV row and deleting those files stay manual. `Profile.broken` is now only for layers kept out on purpose.

### Schema 0.5.0

- A closed way in `power` or `aeroways` is one row. Until 0.4.0 `osmium export` wrote it twice, as a LineString and as the polygon built from it, so every substation, solar panel, hangar and apron was counted twice (a fifth of the rows of both themes in Texas). It is now the polygon, or the line when the tags are linear (`power=line/minor_line/cable`, runways, taxiways).
- `power.voltage` is the highest value of the OSM `voltage` tag, which lists one voltage per circuit (`345000;138000`). A plain integer cast made every such value NULL. The new `power.voltages` column (`INT[]`) keeps all of them in tag order.

Queries that mix older and newer snapshots in one glob need `union_by_name = true`, and counts over older snapshots include the duplicates.

### Schema 0.4.0

- The `geo` metadata declares the `bbox` column as a GeoParquet `covering`, so spec-aware readers use it automatically. DuckDB's writer does not emit a covering (it is not part of GeoParquet 2.0 yet), so `pipeline.py` writes the whole `geo` value through `KV_METADATA`, with `GEOPARQUET_VERSION 'NONE'` so that DuckDB does not add a second `geo` block of its own beside it. That setting governs the metadata only: the geometry column keeps the native `GEOMETRY` logical type and its per-column geo statistics, and file size, row groups and bloom filters are unchanged.
- Each `_manifest.json` records every file's size and sha256, which the catalog publishes as `file:size`.

### Schema 0.3.0 (breaking)

Schema 0.3.0 changed two things:

- The per-file `state` column is now `state_name`. It collided with the `state=<ISO>` path key, and DuckDB's Hive auto-detection silently replaced the region name with the ISO code on globbed reads.
- `osm_id` and `osm_type` are populated. Before, `osm_id` was always NULL and `osm_type` always `'Feature'`.

Queries that mix older and newer snapshots in one glob need `union_by_name = true`.

## Other datasets in the bucket

The repository also carries the builder for FAO GAUL 2024
(`scripts/datasets/gaul.py`, workflow `dataset-gaul.yml`): three layers under
`https://parquetry.geomermaids.com/gaul/2024/` (L1 and L2 as FAO publishes
them, and a country layer L0 dissolved here), each in two layouts of the same
rows: one whole-world file (`GAUL_2024_L1.parquet`) for a single download,
and one file per country (`country=<iso3>/L1.parquet`) for small reads.
Row groups are capped at 4 MiB of geometry (pyarrow and geoarrow, since
DuckDB writes none under 2,048 rows), so a bbox filter on one point reads a
couple of MB even in the largest country file. A `publish` re-run replaces
bytes uploaded as immutable: read the note at the top of `dataset-gaul.yml`
first. Every file has a bbox covering and a sha256 in
`_manifest.json`. Each layer also comes as vector tiles for a web map
(`GAUL_2024_L1.pmtiles`, zoom 0 to 10, L2 from zoom 3), built with
[tylertoo](https://github.com/geoparquet-io/tylertoo) through
`scripts/datasets/pmtiles.py`, which pins the release and fails the build if
a tile over the size cap would drop features; the workflow's `tiles` stage
adds them to the published release without rebuilding it. Its Portolan catalog is at
`https://parquetry.geomermaids.com/gaul/catalog/catalog.json`, rendered by
`scripts/datasets/gaul_catalog.py`. The licence obligations (citation,
disclaimers) are encoded in its `ATTRIBUTION.txt`, quoted from the Terms of
Use shipped inside the FAO archives.

geoBoundaries gbOpen (`scripts/datasets/geoboundaries.py`, workflow
`dataset-geoboundaries.yml`, checked monthly against the current annual
release) adds what GAUL lacks: levels ADM3 to ADM5 where the source goes that
deep, the national agency behind each boundary, and its licence on every row.
One file per level (`ADM0.parquet` to `ADM5.parquet`) and one per country and
level (`country=<iso3>/ADM2.parquet`), the CGAZ world composite
(`CGAZ_ADM0.parquet` to `CGAZ_ADM2.parquet`), each with PMTiles, under
`https://parquetry.geomermaids.com/geoboundaries/<release>/` (`latest.json`
names the current one). Boundaries licensed as a permission to geoBoundaries
alone are left out, there and in CGAZ. Catalog:
`https://parquetry.geomermaids.com/geoboundaries/catalog/catalog.json`
(`scripts/datasets/geoboundaries_catalog.py`).

US Census Bureau TIGER/Line (`scripts/datasets/census.py`, workflow
`dataset-census.yml`, checked weekly against the source's Last-Modified)
sits under `https://parquetry.geomermaids.com/census/tiger/<year>/<product>/`:
one GeoParquet file per GeoPackage layer, named by its TIGER code
(`legislative/cd120.parquet`, `sldu`, `sldl`), columns and NAD83 unchanged,
plus a PMTiles archive each with a `color_index` that keeps neighbouring
districts apart. `census.py`'s PRODUCTS table lists the products built:
legislative, substategeo, nationgeo, school and aiarelated (American Indian,
Alaska Native and Native Hawaiian areas, Alaska Native Regional Corporations,
tribal subdivisions, tribal census tracts and block groups). Portolan catalog at
`https://parquetry.geomermaids.com/census/catalog/catalog.json`
(`scripts/datasets/census_catalog.py`); page at census.geomermaids.com
(`census/`, deployed with `cf deploy` like `nfhl/`).

American Community Survey 5-year estimates, 2020-2024 (`scripts/datasets/acs.py`,
workflow `dataset-acs.yml`, checked weekly against the Summary File's
Last-Modified) sit beside them under
`https://parquetry.geomermaids.com/census/acs/2024/`: 33 curated measures
(population, age, households, income, poverty, home value, rent, tenure,
vacancy, race and Hispanic origin, education, commuting), each with its margin
of error, for states, counties, places, tracts, block groups and ZCTAs.
`<geo>.parquet` is the table keyed by TIGER's GEOID; `<geo>_geo.parquet` joins
it to the TIGER/Line 2026 outline, and `<geo>_geo.pmtiles` holds its vector
tiles (from the TIGER layer's first zoom, with every measure that fits, else
a key subset; `stage=tiles` tiles the published files without a rebuild).
Read from the table-based Summary File (no
API key). The build checks every area against TIGER and that populations add up
block group to tract to county to state, but for a gap in the published file
(14 Suffolk County, NY tracts, listed in `acs.py`'s KNOWN_GAPS). Its collections
are the `acs-2024` sub-catalog of the census catalog (`scripts/datasets/acs_catalog.py`).

The 2020 Census blocks with their counts (`scripts/datasets/blocks.py`, workflow
`dataset-blocks.yml`, checked monthly against the zips' Last-Modified) sit at
`https://parquetry.geomermaids.com/census/tiger/2020/block/`: the 8.1 million
TABBLOCK20 blocks of the 50 states, DC and Puerto Rico with POP20 and
HOUSING20, one `state=<XX>/blocks.parquet` per state, NAD83 as shipped, and
`blocks_h3.parquet`/`blocks_h3.pmtiles`, the counts on H3 cells at
resolutions 4, 6 and 8 with a map. Only the 2020 TIGER/Line blocks carry the
counts. The build fails unless each state's POP20 adds up to its 2020 resident
population in the Census Bureau's apportionment table. The Island Areas' block
files have no counts and are left out. Its collections are the
`tiger-2020-block` sub-catalog (`scripts/datasets/blocks_catalog.py`).

LEHD's LODES jobs, 2024 (`scripts/datasets/lodes.py`, workflow
`dataset-lodes.yml`, checked monthly against the files' Last-Modified and data
vintages) sit at `https://parquetry.geomermaids.com/census/lodes/2024/`: the
All Jobs (JT00) workplace (WAC), residence (RAC) and origin-destination (OD)
tables of the 50 states and DC, per 2020 Census block, one
`state=<XX>/<wac|rac|od>.parquet` per state, LODES's columns unchanged plus
`year` (and `interstate` for the OD aux rows), and the WAC and RAC summed per
2020 tract and county with their TIGER/Line 2020 outlines
(`<wac|rac>_<tract|county>.parquet`), the tracts with PMTiles. LEHD has no OD
and WAC for Alaska after 2016 and Michigan after 2021: those two states come
from their latest year, all three tables, and `year` says so in every row.
The build fails unless each state's WAC jobs equal its OD jobs, and each 2024
state's RAC equals its residents' jobs across every 2024 state's OD. Its
collections are the `lodes-2024` sub-catalog (`scripts/datasets/lodes_catalog.py`).

FEMA's National Risk Index (`scripts/datasets/nri.py`, workflow
built and published from a workstation with
`scripts/datasets/nri_publish_local.sh`, because www.fema.gov refuses GitHub's
runners; `dataset-nri.yml` renders the catalog) sits under
`https://parquetry.geomermaids.com/nri/v1.20/`: one GeoParquet file per level
(`tracts.parquet`, `counties.parquet`, `states.parquet`,
`tribal_counties.parquet`), a PMTiles archive for each, coloured on the
composite rating (on expected annual loss for states, which have no composite), FEMA's hazard table (`hazards.parquet`, the 18 column
prefixes) and its field dictionary. FEMA retired the NRI application in 2025;
the data comes from OpenFEMA, whose paths carry the version (`v120`), so the
upstream check fails when the page lists a newer one rather than rebuilding
silently. Columns are FEMA's; the geometry is reprojected from Web Mercator
to lon/lat. `TRACTFIPS` and `STCOFIPS` join the TIGER/Line tract and county
`GEOID`; the build checks rows and keys against FEMA's table CSV and counts
the keys that differ from TIGER 2026. Portolan catalog at
`https://parquetry.geomermaids.com/nri/catalog/catalog.json`
(`scripts/datasets/nri_catalog.py`).

USGS PAD-US 4.1, the Protected Areas Database of the United States
(`scripts/datasets/padus.py`), sits under
`https://parquetry.geomermaids.com/padus/v4.1/`: one GeoParquet file per
feature class (`combined.parquet`, `fee`, `designation`, `easement`, `marine`,
`proclamation`), the Combined layer also per state
(`combined/state=<XX>/combined.parquet`) and as `combined.pmtiles` coloured on
the GAP status, PAD-US's code tables (`lookups/`) and USGS's FGDC metadata.
The national geodatabase is behind a ScienceBase login: it is downloaded by
hand once per release and built and published from a workstation with
`scripts/datasets/padus_publish_local.sh`; `dataset-padus.yml` checks the
release item monthly (it fails when ScienceBase lists a newer PAD-US or the
item changes) and renders the catalog. Columns are PAD-US's, with each coded
column decoded beside it (`<column>_Desc`); the geometry is reprojected from
USGS's Albers to NAD83 lon/lat (EPSG:4269, like the Census layers), features
crossing the 180th meridian are split there and invalid polygons repaired.
Areas overlap, in the Combined layer too (a designation on fee land, a
proclamation boundary around both): take the union of the geometries, or the
`Fee` category for ownership, never a sum of rows. Portolan catalog at
`https://parquetry.geomermaids.com/padus/catalog/catalog.json`
(`scripts/datasets/padus_catalog.py`).

The US National Address Database (`scripts/datasets/nad.py`, workflow
`dataset-nad.yml`, checked weekly against data.transportation.gov) sits under
`https://parquetry.geomermaids.com/addresses/nad/r24/`: release 24 (compiled
September 30, 2026), 99,226,272 address points as one GeoParquet file per
state (`state=<XX>/addresses.parquet`, 47 files: 45 states, DC and the US
Virgin Islands), NAD's 60 columns unchanged plus
`full_address`, a normalized one-line address for matching, lon/lat
(OGC:CRS84: NAD's coordinates are WGS 84). No national file: the states read
together through the S3 glob
`s3://parquetry/addresses/nad/r24/state=*/addresses.parquet`. Participation is
voluntary: `_coverage.json` lists rows and counties per state and the states
with no rows (Hawaii, Michigan, Mississippi, Nevada, New Hampshire and four
territories in r24), and `addresses_h3.parquet` / `.pmtiles` map the points
on H3 cells. USDOT ships the text file as a 8.5 GB Deflate64 zip of a 42 GB
CSV; `zipfile-inflate64` reads it (`uv run --with zipfile-inflate64`). The
build gate accounts for every row of the CSV. Portolan catalog at
`https://parquetry.geomermaids.com/addresses/catalog/catalog.json`
(`scripts/datasets/nad_catalog.py`).

FEMA's USA Structures (`scripts/datasets/structures.py`, workflow
`dataset-structures.yml`, checked weekly against FEMA's public bucket
`fema-femadata`) sits under `https://parquetry.geomermaids.com/structures/latest/`:
building footprints over 450 square feet, produced by ORNL, one GeoParquet file
per state (`state=<XX>/structures.parquet`, 56 states and territories), FEMA's
columns unchanged (occupancy class and use, height, area, address where known,
census tract, ORNL's population estimate per building with its 95% bounds) bar
the geodatabase's own Shape_Area and Shape_Length, lon/lat (OGC:CRS84). Beside
each file, `cells.parquet` counts footprints, residential footprints and
population on H3 cells (resolutions 4, 6, 8) and `structures.pmtiles` maps them:
population on cells to zoom 12, footprints by occupancy from zoom 13. FEMA
refreshes states in batches, so each state has its own vintage (in
`latest/_manifest.json`) and one path, rewritten when its zip changes; the
weekly run rebuilds only the states that moved, one at a time. Population
estimates are missing on part of some states' residential buildings (DC: about
27% carry one in the 2026-09-13 delivery). Public domain; credit "Oak Ridge
National Laboratory (ORNL); FEMA Geospatial Response Office". Portolan catalog
at `https://parquetry.geomermaids.com/structures/catalog/catalog.json`
(`scripts/datasets/structures_catalog.py`).

The USFWS National Wetlands Inventory (`scripts/datasets/nwi.py`, workflow
`dataset-wetlands.yml`, checked weekly; FWS publishes in October and May) sits
under `https://parquetry.geomermaids.com/wetlands/nwi/<release>/`, the release
being FWS's "last updated" month (`2026-10`): one GeoParquet file of wetland
and deepwater polygons per state or territory (`state=<XX>/wetlands.parquet`;
`UM` for Palmyra and Kingman), FWS's `ATTRIBUTE` (Cowardin code),
`WETLAND_TYPE`, `ACRES` and `NWI_ID` with the code spelled out from FWS's NWI
Code Definitions table (`codes.parquet`), the mapping projects with their
imagery year (`projects.parquet`) and `wetlands.pmtiles` coloured on
`WETLAND_TYPE`. FWS's 53 state downloads overlap at the borders (47% of Rhode
Island's polygons are also in Massachusetts' download, sometimes cut
differently): each `NWI_ID` is kept once, in the file of the state that holds
its interior point, from that state's own download. The geometry is
reprojected from FWS's three Albers projections to NAD83 lon/lat (EPSG:4269).
The workflow splits the national build into jobs through a scratch prefix
(`wetlands/_work/<release>/`, removed once published): six staging jobs by
groups of units, one dedup job on the units' indexes, six writing jobs by
groups of states, then one job that assembles and publishes.
Alaska (an 11.8 GB zip) does not fit a runner: the workflow builds every other
unit and `scripts/datasets/nwi_publish_ak.sh` builds Alaska into the same
release from a workstation, then `scripts/datasets/nwi_tiles_local.sh` draws
the map from every published state on the same workstation (a runner's disk
is too small for it), then the workflow's `catalog` stage. Public domain; not a jurisdictional delineation.
Portolan catalog at `https://parquetry.geomermaids.com/wetlands/catalog/catalog.json`
(`scripts/datasets/nwi_catalog.py`).

Gazetteers (`scripts/datasets/gazetteer.py`, workflow `dataset-gazetteer.yml`,
checked weekly) sit under `https://parquetry.geomermaids.com/gazetteer/`: the
Census Bureau's 2026 Gazetteer Files (`census/2026/<code>.parquet`, 17 files
named after the TIGER/Line layer codes: `place`, `county`, `zcta520`, `cd120`...,
every column as published, the internal point as a NAD83 point; GEOID joins
TIGER/Line and the ACS) and GeoNames (`geonames/latest/geonames.parquet`, about
13.5 million names worldwide with decoded feature types, country, admin1 and
admin2 names; the same rows under `country=<CC>/geonames.parquet`, `none` for
rows without a country; and `cities1000.parquet`, the populated places of 1,000
people or more plus seats of government, with `cities1000.pmtiles` for map
labels). GeoNames republishes its dump daily; `latest/` is rebuilt weekly and
keeps no dated snapshots. The build checks rows against the sources, GEOID and
geonameid uniqueness, coordinates, and every Census GEOID against TIGER/Line.
Census: public domain; GeoNames: CC BY 4.0. Portolan catalog at
`https://parquetry.geomermaids.com/gazetteer/catalog/catalog.json`
(`scripts/datasets/gazetteer_catalog.py`), one sub-catalog per source;
thumbnails under `catalog/thumbnails/gazetteer/`.

US wildfire perimeters (`scripts/datasets/fire.py`, workflow `dataset-fire.yml`)
sit under `https://parquetry.geomermaids.com/fire/`, in two groups.
`wfigs/latest/` holds NIFC's Wildland Fire Interagency Geospatial Services
layers, read from their public ArcGIS FeatureServers three times a day and
rebuilt when a layer's `lastEditDate` has moved: `current.parquet` (the fires
burning now), `year_to_date.parquet`, `all_since_2016.parquet` (every WFIGS
perimeter) and `incidents_ytd.parquet` (this year's points of origin), with a
PMTiles archive per perimeter layer. Each layer is read in pages by OBJECTID up
to the highest one at the start, so the edits NIFC makes every few minutes do
not shift the pages; the gate compares the rows read with the server's count
for the same range. `mtbs/latest/mtbs_perimeters.parquet` and `.pmtiles` hold
the Monitoring Trends in Burn Severity burned areas (large fires since 1984,
USGS and USDA Forest Service), checked weekly: the zip is regenerated daily
with the same content, so the build hashes the shapefile inside and rebuilds
only when it changed. 42 of WFIGS's 119 perimeter columns are kept (32 of the incident layer's), named as
WFIGS names them, dates as UTC timestamps; MTBS's columns are all kept. Lon/lat
(MTBS reprojected from NAD83), invalid polygons repaired and counted. An empty
current layer (no active fire) is published with its columns and no rows.
US federal works; WFIGS comes with a disclaimer only, MTBS asks for
acknowledgement. Portolan catalog at
`https://parquetry.geomermaids.com/fire/catalog/catalog.json`
(`scripts/datasets/fire_catalog.py`); thumbnails under
`catalog/thumbnails/fire/`.

MassGIS, the Massachusetts Bureau of Geographic Information
(`scripts/datasets/massgis.py`, workflow `dataset-massgis.yml`, checked
weekly), sits under `https://parquetry.geomermaids.com/massgis/<theme>/`: one
GeoParquet file and one PMTiles archive per current statewide vector layer,
read from MassGIS's public download bucket, grouped in 20 themes (parcels,
buildings, boundaries, water, habitat and so on). `massgis_layers.csv` lists
the layers built, one row each; dated copies, regional splits and indexes are
left out. Columns are MassGIS's and the CRS stays Massachusetts State Plane
(EPSG:26986). The statewide tax parcels come as two files joined on
`LOC_ID`: `parcels/l3_taxpar_poly.parquet` (polygons) and
`parcels/l3_assess.parquet` (assessor records, plain Parquet). A weekly run
compares each layer's zip ETags with `massgis/_source.json` and rebuilds only
the layers that moved. The densest layers tile from zoom 12; below it, their
archive holds an overview instead (H3 cells with the dominant class or a
count per km2, or the major roads only, `OVERVIEWS` in `massgis.py`), so a map
of the whole state still shows them. Portolan catalog at
`https://parquetry.geomermaids.com/massgis/catalog/catalog.json`
(`scripts/datasets/massgis_catalog.py`), one sub-catalog per theme.

The Maine GeoLibrary (`scripts/datasets/maine.py`, workflow
`dataset-maine.yml`, checked weekly) sits under
`https://parquetry.geomermaids.com/maine/<theme>/`: one GeoParquet file and
one PMTiles archive per statewide vector layer, 240 layers in 7 themes
(boundaries and parcels, places, land, habitat, marine, coast, geology), read
page by page from the GeoLibrary's ArcGIS Online feature services, the rows
checked against each service's count, and 70 layers in an eighth, `dep`: the
Maine Department of Environmental Protection's own map services on
gis.maine.gov (sites and spills, tanks, landfills, wastewater discharges,
PFAS, water quality assessment and classification, lakes, biomonitoring,
seagrass, dams). Left out: the Chapter 500 natural drainageways (940,000
full-resolution lines, about 36 GB of JSON to read) and the 1,000 and 2,000 ft
public water supply buffers (their service returns no geometry).
`maine_layers.csv` lists the published layers, one row
per source layer with its server; layers published one per year or per kind
are folded into one file each: the Department of Marine Resources' shellfish
P90 scores and NSSP classifications and DEP's seagrass surveys and water
classification networks (`year`), DEP's water classification changes
(`from_year`, `to_year`) and recycling locations (`category`). Label layers,
catalogue footprints, imagery indexes, tables and copies are left out, and so
are the 2-ft contours. Columns are the publishers' and each layer keeps its
CRS (UTM zone 19N, EPSG:26919, for most). The only terms stated are "Access:
Public. Use: User accepts risk." (the GeoLibrary's); DEP's services state
none. A weekly run rebuilds the layers whose last edit or count moved (DEP's
give no edit dates: count, highest object id, fields, and once a month), and
uploads only the files whose bytes changed; a run starts no layer after 4.5
hours and leaves the rest to the next. Portolan catalog at
`https://parquetry.geomermaids.com/maine/catalog/catalog.json`
(`scripts/datasets/maine_catalog.py`), one sub-catalog per theme.
The Maine, NH, New York and California builders share their engine: `arcgis_layers.py` (fetch,
fingerprints, manifests) and `arcgis_catalog.py` (the catalog); each state is
a profile of it. The engine builds three layers at a time (one of over a
million features at most), reads large layers four pages at a time, and on
a publish run uploads each layer as soon as it is built, so a run cut short
keeps everything it published.

NH GRANIT (`scripts/datasets/nh.py`, workflow `dataset-nh.yml`, checked
weekly) sits under `https://parquetry.geomermaids.com/nh/<theme>/`: one
GeoParquet file and one PMTiles archive per statewide vector layer, 101 files
in 9 themes (boundaries and districts, parcels, transportation and utilities,
facilities, water, geology and soils, conservation and wildlife, coast, land
use), read from the NH Geodata Portal's ArcGIS services on nhgeodata.unh.edu
the same way as Maine's. Every layer is in NAD83(NSRS2007) / New Hampshire, US
survey feet (EPSG:3437), the server projecting the few published in another
CRS. `nh_layers.csv` lists the published layers; the 2023 sea-level-rise
scenarios, groundwater rise, the areas vulnerable to groundwater rise and the
simulated saltwater intrusion are folded into one file each with a `scenario`
column. The sea-level-rise, groundwater and SLAMM layers have no PMTiles:
traced from rasters, they overflow a 4 MB tile even at zoom 14. The parcels
are tiled from zoom 12. Left out: imagery and LiDAR rasters, the 2-ft contours, the canopy
height polygons, NWI Plus, the 2012 districts, the items whose terms say
distribution is discouraged (the Great Bay eelgrass years, the dam inventory,
lake bathymetry, NPDES), and the coastal impervious surfaces (their map
services support neither paging nor statistics). Credit NH GRANIT. The portal
gives no edit dates: a layer is rebuilt when its count, highest object id or
fields move (GRANIT replaces a layer when it updates it). Portolan catalog at
`https://parquetry.geomermaids.com/nh/catalog/catalog.json`
(`scripts/datasets/nh_catalog.py`), one sub-catalog per theme.

New York State (`scripts/datasets/ny.py`, workflow `dataset-ny.yml`, checked
weekly) sits under `https://parquetry.geomermaids.com/ny/<theme>/`: one
GeoParquet file and one PMTiles archive per statewide vector layer, 98 files
in 9 themes (boundaries and districts, tax parcels, addresses and streets,
transportation, facilities and permits, wetlands and habitat, coast and
waterfronts, community development, historic preservation), read from the
agencies' ArcGIS services listed on the NYS GIS Clearinghouse
(data.gis.ny.gov) the same way as Maine's and NH's. Every layer is in NAD83 /
UTM zone 18N (EPSG:26918), the server projecting the others. `ny_layers.csv`
lists the published layers; the school layers, polling sites, Natural
Heritage important areas, NYSDOT's material suppliers, the Thruway rest stops
and the tax-credit tracts are folded into one file each with a `category`
column, the South Shore benthic habitat surveys with a `year` column. The tax
parcels (polygons for the 38 counties that allow sharing) and the parcel
centroids (all 62) leave out the owner names and mailing addresses (the
profile's `drop_columns`, listed in the manifest as `columns_left_out`). Left
out: the layers whose terms forbid redistribution (most of DEC's, OPRHP's
parks, trails and National Register listings, TNC's forest blocks), county
and local layers, indexes, rasters, the building footprints (USA Structures
covers them) and the Census Bureau layers already on parquetry. Credit the
NYS GIS Clearinghouse and the agency each layer names. Portolan catalog at
`https://parquetry.geomermaids.com/ny/catalog/catalog.json`
(`scripts/datasets/ny_catalog.py`), one sub-catalog per theme.

California (`scripts/datasets/ca.py`, workflow `dataset-ca.yml`, checked
weekly) sits under `https://parquetry.geomermaids.com/ca/<theme>/`: one
GeoParquet file and one PMTiles archive per statewide vector layer, 457 files
in 9 themes (boundaries and districts, tax rate areas, transportation, fire,
water, land and geology, fish and wildlife, coast and state lands,
communities and facilities), read from the departments' ArcGIS services
listed on the California State Geoportal (gis.data.ca.gov) the same way as
the other states'. Every layer is in NAD83 / California Albers (EPSG:3310).
`ca_layers.csv` lists the published layers; folded into one file each: the
762 CWHR species ranges and the 96 regional VegCAMP vegetation maps
(`category`), the elk, deer and pronghorn herds, the Board of Equalization's
tax rate areas by county, Important Farmland and the sales and use tax rates
by `year`. Caltrans' climate vulnerability is one file per hazard (the same
612,000 road segments, each hazard with its own columns). The
vegetation maps keep the 22 fields at least half of them share as columns;
each map's other fields are in `other_attributes`, a JSON object. The
species ranges, the vegetation maps and the Important Farmland history have
no PMTiles (too many overlapping or detailed polygons for a tile; the most
recent farmland survey has its own). Left out:
the layers whose terms forbid redistribution or commercial use (the Energy
Commission's, wherever hosted; CGS seismic hazard zones), Esri's own layers,
rasters (the predicted habitat models, for a later raster dataset), layers covering
less than a fifth of the state (local studies), provider directories, field
survey records, live feeds and older editions. Credit the department each
layer names; Fish and Wildlife's are CC BY 4.0. Portolan catalog at
`https://parquetry.geomermaids.com/ca/catalog/catalog.json`
(`scripts/datasets/ca_catalog.py`), one sub-catalog per theme.

Washington (`scripts/datasets/wa.py`, workflow `dataset-wa.yml`, checked
weekly) sits under `https://parquetry.geomermaids.com/wa/<theme>/`: one
GeoParquet file and one PMTiles archive per statewide vector layer, 458 files
in 11 themes (boundaries and districts, parcels and public land survey,
transportation, water and environment, geology and geologic hazards, forests
and forest practices, coast and aquatic lands, fish and wildlife, parks and
recreation, emergency management and wildfire, health and communities), read
from the agencies' ArcGIS services listed on the Washington Geospatial Open
Data Portal (geo.wa.gov) the same way as the other states'. Every layer is in
NAD83(HARN) / Washington South, US survey feet (EPSG:2927). The statewide tax
parcels (3.3 million, all 39 counties) carry no owner names upstream; their
PMTiles run from zoom 12 to 14 in tiles of up to 4 MB, with the parcel
number, the site address and the land use code, and the layer is built with
no other beside it. The riparian management zones (2.3 million) the same way,
with their zone, and the surface water quality standards (1.2 million) with
the water body name and its aquatic life use. The Department of Health's languages spoken at home (one
copy of each school district per year and language) are GeoParquet only.
`wa_layers.csv` lists the published layers; folded into one file each:
WSDOT's historic traffic counts and sections by `year`, its stormwater assets
(one file per geometry) and facilities by `category`. The ShoreZone
inventory's 13 layers, the same 7,365 shore units each with its own
attributes, are joined on `UNIT_ID` into one file. Left out: copies of
national datasets published elsewhere (NHD, the Watershed Boundary Dataset,
GNIS, Census TIGER), rasters, layers covering less than a fifth of the state,
indexes of surveys and imagery, older editions, per-year and per-indicator
layers whose content is in another layer, Emergency Management's Hazus model
inputs and Commerce's zoning atlas prototype. No layer's terms forbid
redistribution or commercial use; credit the agency each layer names. Portolan
catalog at `https://parquetry.geomermaids.com/wa/catalog/catalog.json`
(`scripts/datasets/wa_catalog.py`), one sub-catalog per theme.

Oregon (`scripts/datasets/oregon.py`, workflow `dataset-or.yml`, checked
weekly) sits under `https://parquetry.geomermaids.com/or/<theme>/`: one
GeoParquet file and one PMTiles archive per statewide vector layer, 85 files
in 10 themes (boundaries and planning, addresses and public land survey,
transportation, water and water rights, fish and wildlife, geology and
geologic hazards, land and agriculture, coast, public safety, communities),
read from the agencies' ArcGIS services listed on the Oregon GEOHub
(geohub.oregon.gov) the same way as the other states'. Every layer is in
NAD83(HARN) / Oregon GIC Lambert, international feet (EPSG:2992).
`oregon_layers.csv` lists the published layers; folded into one file each by
`category`: the water rights' points of diversion and places of use (75
layers, by source and use), ODFW's fish habitat distribution (136 species
layers; streams and lakes apart) and DOGAMI's liquefaction hazard classes.
Left out: copies of national datasets published elsewhere (NHD, 3DHP, WBD,
GNIS, Census, NWI, wilderness areas, USFS boundaries), the statewide building
footprints (USA Structures covers them, as for New York), rasters, layers
covering less than a fifth of the state, indexes of studies and the yearly
urban growth boundaries (the history layer has them). The GEOHub's terms
allow any lawful use of its public data, commercial use included; credit the
agency each layer names. The Oregon Spatial Data Library's framework
downloads are not read yet. Portolan catalog at
`https://parquetry.geomermaids.com/or/catalog/catalog.json`
(`scripts/datasets/oregon_catalog.py`), one sub-catalog per theme.

Vermont (`scripts/datasets/vt.py`, workflow `dataset-vt.yml`, checked
weekly) sits under `https://parquetry.geomermaids.com/vt/<theme>/`: one
GeoParquet file and one PMTiles archive per statewide vector layer, 282 files
in 11 themes (boundaries, districts and zoning; parcels, addresses and
protected lands; transportation; water; habitat and species; forests, farms
and recreation; geology and soils; energy, utilities and broadband; waste
and hazardous sites; health and emergency services; communities), read from
the agencies' ArcGIS services listed on the Vermont Open Geodata Portal
(geodata.vermont.gov, VCGI) the same way as the other states'. Every layer
is in NAD83 / Vermont (EPSG:32145, metres). `vt_layers.csv` lists the
published layers; folded into one file each: the towns' zoning districts and
overlays (371 maps from the regional planning commissions, `category`
"<town>: <map>", the columns they share kept and each map's others in
`other_attributes`), the broadband status 2019 to 2026 (`year`) and the
prior years of TickTracker reports. The parcels leave out the owner names
and mailing addresses. Left out: the regional planning commissions' other
layers, copies of national datasets published elsewhere (Census, NWI, NHD,
WBD, GNIS), the statewide building footprints (USA Structures covers them),
older editions, rasters, layers covering less than a fifth of the state,
indexes of maps and surveys, and the SGA phase 2 reach segment breaks (their
service lists its ids but answers no query for its features). Credit the
agency each layer names; the 71
layers their publisher marks CC BY-SA 4.0 keep that licence, and their
collections say so. Portolan catalog at
`https://parquetry.geomermaids.com/vt/catalog/catalog.json`
(`scripts/datasets/vt_catalog.py`), one sub-catalog per theme.

Rhode Island (`scripts/datasets/ri.py`, workflow `dataset-ri.yml`, checked
weekly) sits under `https://parquetry.geomermaids.com/ri/<theme>/`: one
GeoParquet file and one PMTiles archive per statewide vector layer, 138 files
in 13 themes (boundaries, districts and zoning; E-911 addresses, roads and
emergency services; transportation; water, wetlands and groundwater; the
coast and Narragansett Bay; flooding, storm surge and sea level rise;
habitat; land use, land cover and forests; conservation lands and
recreation; geology and soils; utilities, energy and waste; historic sites;
communities), read from the ArcGIS services listed on RIGIS (rigis.org, the
Rhode Island Geographic Information System, hosted by URI's Environmental
Data Center) the same way as the other states'. Every layer is in NAD83 /
Rhode Island (EPSG:3438, US survey feet). RIGIS publishes no statewide
parcels. Left out: copies of national datasets published elsewhere (Census,
NWI, WBD, NOAA's shoreline, NGS benchmarks), the statewide building
footprints (USA Structures covers them), the contours (3DEP covers them),
older editions, the 2010-2014 broadband programme's layers, imagery tile
services, map sheet indexes and three local layers. Terms: the RIGIS licence
agreement, layers as is, acknowledge both RIGIS and the layer's producer.
Portolan catalog at `https://parquetry.geomermaids.com/ri/catalog/catalog.json`
(`scripts/datasets/ri_catalog.py`), one sub-catalog per theme.

Connecticut (`scripts/datasets/ct.py`, workflow `dataset-ct.yml`, checked
weekly) sits under `https://parquetry.geomermaids.com/ct/<theme>/`: one
GeoParquet file and one PMTiles archive per statewide vector layer, 130 files
in 12 themes (boundaries; parcels and assessor records; roads, transit and
highway assets; water, watersheds and water quality; the coast and Long
Island Sound; hurricanes and erosion; habitat and wildlife; open space,
trails and boat launches; geology and soils; drainage, sewers and regulated
sites; communities, environmental justice and housing; broadband), read from
the ArcGIS services of DEEP, CTDOT and the CT GIS Office listed on the CT
Geodata Portal (geodata.ct.gov) the same way as the other states'. Every
layer is in NAD83(2011) / Connecticut (EPSG:6434, US survey feet). The
statewide parcels carry the towns' assessor (CAMA) records without the owner
names and mailing addresses. Left out: UConn's crash repository extracts,
CTDOT's basemap map service, copies of national datasets published elsewhere
(Census districts and ACS, NWI, WBD), building footprints and impervious
surfaces, the contours and steep slopes (3DEP covers them), older editions,
and the historic resources and districts (CC BY-NC-ND). Terms: most layers
CC0 1.0, the others with no licence but their publisher's disclaimer.
Portolan catalog at `https://parquetry.geomermaids.com/ct/catalog/catalog.json`
(`scripts/datasets/ct_catalog.py`), one sub-catalog per theme.

The Appalachian National Scenic Trail (`scripts/datasets/appalachian_trail.py`,
workflow `dataset-appalachian-trail.yml`, checked weekly) sits under
`https://parquetry.geomermaids.com/appalachian-trail/<theme>/`: one GeoParquet
file and one PMTiles archive per layer, 14 files in 4 themes. From the park's
interactive web map, read from the National Park Service's ArcGIS services
the same way as the states' layers: the centerline, side trails, trail club
sections and the 500-foot buffer; shelters, campsites, privies, parking,
vistas and bridges; the land tracts the trail is managed through. From the
Appalachian Trail Conservancy's public map: the A.T. Communities and the
Conservancy's half-mile points (`trail/half_mile_points`, the official A.T.
mileage; credit the Conservancy). Computed here, `trail/route`: the
centerline's segments joined (they break in 35 places, by up to 3.8 m),
ordered and drawn from Springer Mountain to Katahdin and cut at the
half-mile points, with `mile_from` and `mile_to` in official A.T. miles;
each facility gets `trail_mile` and `trail_offset_m`, for distances along
the trail. Every layer is in NAD83 (EPSG:4269).
`appalachian_trail_layers.csv` lists the published layers. Left out: the web
map's National Wilderness Preservation System layer (national, another
publisher) and the treadway layer the web map does not show. Credit the
National Park Service, Appalachian National Scenic Trail, and the
Appalachian Trail Conservancy. Portolan catalog at
`https://parquetry.geomermaids.com/appalachian-trail/catalog/catalog.json`
(`scripts/datasets/appalachian_trail_catalog.py`), one sub-catalog per theme.

The Pacific Crest and Continental Divide National Scenic Trails
(`scripts/datasets/pacific_crest_trail.py` and
`scripts/datasets/continental_divide_trail.py`, workflows
`dataset-pacific-crest-trail.yml` and `dataset-continental-divide-trail.yml`,
checked weekly) sit under `https://parquetry.geomermaids.com/pacific-crest-trail/`
and `https://parquetry.geomermaids.com/continental-divide-trail/`, one
GeoParquet file and one PMTiles archive per layer, every layer in WGS 84
(EPSG:4326). The Pacific Crest Trail Association's services: the centerline
(CC BY 4.0), the half-mile markers (official PCT miles) and the trail towns for
resupply. The Continental Divide Trail Coalition's services: the trail
sections and the half-mile markers (both marked CC BY), parking, trailheads
and mail drops, campgrounds, the backcountry campsites of Rocky Mountain,
Yellowstone and Glacier National Parks (one file, `category` names the park),
water caches, gateway communities and post offices. Computed here as for the
Appalachian Trail (`scripts/datasets/trail_route.py`, shared by the three
trails): `trail/route`, cut at the half-mile markers with `mile_from` and
`mile_to` in official miles, and `trail_mile` and `trail_offset_m` on each
facility and town. The CDT route is the primary route only; its alternates
(Chief Mountain, Tonahutu Creek) stay in `trail/sections`. Credit the Pacific
Crest Trail Association and the Continental Divide Trail Coalition. Portolan
catalogs at `https://parquetry.geomermaids.com/pacific-crest-trail/catalog/catalog.json`
and `https://parquetry.geomermaids.com/continental-divide-trail/catalog/catalog.json`.

USGS base rasters, linked (`scripts/datasets/usgs_rasters_catalog.py`,
workflow `dataset-usgs-rasters.yml`, weekly): a Portolan catalog at
`https://parquetry.geomermaids.com/usgs-rasters/catalog/catalog.json` of
Cloud-Optimized GeoTIFFs served elsewhere, metadata only, no raster copied.
`usgs-3dep-13` lists the 3DEP 1/3 arc-second DEM tiles (one item per
one-degree tile) in the USGS's public bucket prd-tnm; six `annual-nlcd-*`
collections list the Annual NLCD Collection 1 CONUS mosaics (land cover,
impervious surface and descriptor, change, confidence, spectral change; one
item per year, 1985 to 2024) on the public Source Cooperative mirror, the
USGS's own bucket being requester-pays. Each run lists both buckets, so the
catalog follows what the USGS adds or replaces. The collection thumbnails are
committed under `catalog/thumbnails/usgs-rasters/`, rendered from the files'
overviews by the script's `thumbnails` command. NAIP imagery is linked from
the root catalog to Microsoft Planetary Computer's collection, with our guide
at `catalog/naip/AGENTS.md`.

The same workflow builds a 3DEP tile index (`scripts/datasets/usgs_dem_index.py`)
at `https://parquetry.geomermaids.com/usgs-rasters/index/`: `3dep-tiles.parquet`,
one GeoParquet row per tile of the 1 m DEM (every lidar project, overlaps kept,
with the project's acquisition dates), the 1/3 and the 1 arc-second DEMs, each
with its URL, CRS (EPSG and PROJ string), grid, nodata and elevation range from
its GeoTIFF header; and two PMTiles grids of the footprints
(`3dep-1m-tiles.pmtiles`, `3dep-arcsec-tiles.pmtiles`) for map pickers such as
Geobox's Elevation page. GDAL's GTI driver reads the Parquet index as one
mosaic (`-oo LOCATION_FIELD=url`). Rows of unchanged tiles are reused, so a
weekly run reads only the headers of new or replaced tiles.

The Copernicus DEM GLO-30 (the world at about 30 m) has the same kind of
index, built weekly by `dataset-copernicus-dem.yml`
(`scripts/datasets/copernicus_dem_index.py`) at
`https://parquetry.geomermaids.com/copernicus-dem/index/`:
`copernicus-glo30-tiles.parquet` (the 3DEP index's columns, one row per
1 degree tile, elevation range from each tile's XML) and
`copernicus-glo30-tiles.pmtiles`. The COGs stay in the AWS Open Data bucket
`copernicus-dem-30m`, which sends no CORS headers. Its Portolan catalog
(`copernicus_dem_catalog.py`) is at `copernicus-dem/catalog/`, linked from the root. Credit: "© DLR e.V.
2010-2014 and © Airbus Defence and Space GmbH 2014-2018 provided under
COPERNICUS by the European Union and ESA; all rights reserved."

GEM-15 (Google's elevation models at 15 m: a bare-earth terrain model and a
surface model, about half the land) has the same kind of index, built weekly
by `dataset-gem15.yml` (`scripts/datasets/gem15_index.py`) at
`https://parquetry.geomermaids.com/gem-15/index/`: `gem15-tiles.parquet`
(the 3DEP index's columns, two rows per 1 degree cell, products `gem15-dtm`
and `gem15-dsm`) and `gem15-tiles.pmtiles`. The COGs stay in Google's public
bucket `climate-and-sustainability` (CORS open), in WGS 84 / UTM, heights
above EGM96. No Portolan catalog yet. Credit: "GEM-15, Google, CC BY 4.0."

Sentinel-2 Level-2A has a scene index, built once a day by
`dataset-sentinel2.yml` (`scripts/datasets/sentinel2_index.py`) at
`https://parquetry.geomermaids.com/sentinel-2/index/`: one Parquet file per
year, `year=<YYYY>/scenes.parquet`, one row per scene of Element 84's Earth
Search collection `sentinel-2-c1-l2a` (about 31 million since 2015, 14,000
more a day), and `index.json` (rows per year, the newest scene). Columns: the
scene id, its MGRS `tile`, `datetime`, `cloud_cover`, `nodata_percent` (the
part of the square with no image), snow, vegetation and water percentages,
the platform, the centre (`lat`, `lon`) and the box of the imaged part
(`west`, `south`, `east`, `north`). Rows are sorted by tile then time in row
groups of 20,000, so a filter on `tile` reads one or two row groups of a year
(DuckDB-Wasm in a browser, a square over three months: 16 requests, 0.9 MB of
a 170 MB file):

```sql
SELECT id, datetime, cloud_cover FROM read_parquet(
  'https://parquetry.geomermaids.com/sentinel-2/index/year=2026/scenes.parquet')
WHERE tile = '31TGL' AND cloud_cover < 20 ORDER BY datetime DESC;
```

No file is copied: a scene's COGs stay in Element 84's bucket on AWS Open
Data, in a folder that follows from the row (the script's header gives the
rule). A run asks the API only for the scenes it changed since the last one
and rewrites the current year's file; every year is counted against the API
(a year that differs is read again), and a run fails when the newest scene
is more than 36 hours old. The host answers a HEAD that carries a Range
with 200: DuckDB-Wasm reads it by ranges with `reliableHeadRequests: false,
allowFullHTTPReads: true`.
Geobox's Sentinel-2 page and its assistant tool read this index. The squares
it holds are at `sentinel-2/grid/` (`sentinel2_grid.py`): `mgrs.parquet`
(GeoParquet: `mgrs_tile`, `epsg`, the square's exact 109.8 km outline computed
from its MGRS id in its UTM zone, split at the antimeridian) and
`mgrs.pmtiles` (layer `mgrs`, property `mgrs_tile`, zoom 1 to 8), rebuilt
only when a square appears in or leaves the index. Its Portolan catalog
(`sentinel2_catalog.py`, rebuilt by every run) is at `sentinel-2/catalog/`,
linked from the root. Credit:
"Contains modified Copernicus Sentinel data, processed by ESA; catalogued and
hosted by Element 84 (Earth Search)."

State thematic rasters (`scripts/datasets/rasters.py`, the raster sibling of
the ArcGIS engine; one profile per state, `ca_rasters.py` and
`nh_rasters.py`, workflows `dataset-ca-rasters.yml` and
`dataset-nh-rasters.yml`, weekly): one Cloud-Optimized GeoTIFF per raster
under `https://parquetry.geomermaids.com/<state>/rasters/<theme>/`, on the
publisher's grid with its values (never reprojected or resampled), ZSTD,
tiles of 512, overviews, with the publisher's colours as the COG's colour
table, its value table as `<item>.classes.parquet` and a thumbnail. Two
readers: a publisher's archive (CDFW's file library) or an ArcGIS image
service read with exportImage at its own grid, block by block, each block's
grid checked. Every COG is checked against its source before upload (COG
layout, grid, CRS, nodata, GDAL's checksum of every cell). GDAL is the
3.13.3 command-line tools (the `ghcr.io/osgeo/gdal` image in the
workflows), so the bytes are the same from a workstation with that
version. California: the CWHR predicted habitat of 517 species
(`ca_rasters_items.csv`; CDFW's withheld sensitive species are not public),
CC BY 4.0. New Hampshire: the Wildlife Action Plan 2025 habitat land cover
from NH GRANIT. Portolan catalogs at
`https://parquetry.geomermaids.com/<state>/rasters/catalog/catalog.json`
(`rasters_catalog.py`), one sub-catalog per theme, one collection per raster,
each a "Rasters" child of its state's catalog.

Natural Earth v5.1.2 (`scripts/datasets/natural_earth.py`, workflow
`dataset-natural-earth.yml`, on demand: the release is static) sits under
`https://parquetry.geomermaids.com/natural-earth/v5.1.2/<scale>/` (10m, 50m,
110m): one GeoParquet file per layer (`10m/admin_0_countries.parquet`,
countries, states and provinces, populated places, urban areas, airports,
ports, time zones, coastline, land, ocean, rivers, lakes, graticules), every
column as Natural Earth publishes it, lon/lat. `natural_earth_layers.csv`
lists the layers, one row each. The build checks each layer's row count and
columns against its shapefile and refuses a zip newer than v5.1.2; the few
invalid polygons are repaired with ST_MakeValid and counted in
`_manifest.json`. Each file has its own PMTiles archive beside it
(`<scale>/<layer>.pmtiles`, tile layer `<layer>`, every column when the tiles
fit the size cap, else the naming columns). Each scale also has one PMTiles world basemap
(`<scale>/basemap.pmtiles`, every layer in one tile layer `ne`, told apart
by `ne_layer`, clipped to the Web Mercator band) and a MapLibre style over
it (`<scale>/basemap-style.json`). Public domain. Portolan catalog at
`https://parquetry.geomermaids.com/natural-earth/catalog/catalog.json`
(`scripts/datasets/natural_earth_catalog.py`), one sub-catalog per scale;
its thumbnails are committed under `catalog/thumbnails/natural-earth/`.

Geobox's samples (`scripts/datasets/geobox_samples.py`, no workflow: the
sources are static, rebuilt by hand) sit under
`https://parquetry.geomermaids.com/geobox-samples/<sample>/`: New York City's
1.08 million building footprints (`nyc/nyc_buildings.parquet`, NYC Open Data)
and the City of Los Angeles's 114 neighborhoods
(`la/la_neighborhoods.parquet`, Los Angeles Times via the City's GeoHub, CC BY
4.0), the useful columns typed, each with a PMTiles archive. Geobox's Get
started links them and credits each from its collection in the Portolan
catalog at `https://parquetry.geomermaids.com/geobox-samples/catalog/catalog.json`
(`scripts/datasets/geobox_samples_catalog.py`). Publish the data with the
census workflow's rclone commands (`--filter`, not `--include` with
`--exclude`), then the catalog with its `publish` command.

Corine Land Cover 2018 (`scripts/datasets/clc.py`, workflow
`dataset-clc.yml`) sits under `https://parquetry.geomermaids.com/clc/2018/`
as one Europe file (`clc_2018.parquet`) and one file per country
(`country=<alpha-2>/clc_2018.parquet`), EPSG:3035. CLC has no country of its
own: each polygon goes whole to the GAUL country it overlaps most, or the
nearest one, so no polygon is cut and the country files add up to the Europe
file. The source is the published Europe file itself (the Copernicus
download needs an EU Login); the first publish keeps its original bytes in
`clc/_source/`. `clc_2018_h3.parquet` aggregates it on H3 cells (dominant
class and the share of each CLC group, resolutions 3 to 7), and
`clc_2018.pmtiles` draws it on a web map: those cells up to zoom 8, where the
polygons do not fit in tiles, then the polygons to zoom 12, as Fields of the
World does with its cells. Every feature carries `Code_18` and its official
legend `color` and `label` from `meta/clc_legend.json`
(`scripts/datasets/clc_tiles.py`, DuckDB's h3 extension and tylertoo, the
workflow's `tiles` stage). Its Portolan catalog is at
`https://parquetry.geomermaids.com/clc/catalog/catalog.json`, rendered by
`scripts/datasets/clc_catalog.py`.

FEMA's National Flood Hazard Layer (`scripts/datasets/nfhl.py`) sits under
`https://parquetry.geomermaids.com/nfhl/latest/` as one file per FEMA
county-wide delivery (`state=<XX>/<DFIRM_ID>.parquet`), EPSG:4269 as FEMA
delivers it, with an index of those files (`counties.parquet`: bbox, date,
rows, sha256). FEMA replaces a delivery when it changes, about three a day
on a day that has any, so the layout follows that unit: `dataset-nfhl.yml`
runs three times a day, reads FEMA's list, runs the pipeline of
[nfhl-geoparquet-workshop](https://github.com/gsueur/nfhl-geoparquet-workshop)
(download, normalization, subdivision) on the deliveries republished since
the index, and uploads only those files, then the index and the manifests.
The script sorts each delivery along a Hilbert curve, writes the bbox
covering, and checks that rows and geometries are the pipeline's.
`changes.json` lists what each day replaced; `skipped.json` the listed
deliveries that hold no flood layer. `latest/` is the only version, no
frozen copies. The whole country was
built once on a workstation (90 GB of FEMA ZIPs, `nfhl.py bootstrap`). Rows
are pieces of at most 100 vertices, not FEMA zones: `ATTRIBUTION.txt` says
how to count and reassemble zones, and that the files are not for official
flood determinations. Its Portolan catalog is at
`https://parquetry.geomermaids.com/nfhl/catalog/catalog.json`, rendered by
`scripts/datasets/nfhl_catalog.py` after each daily update.

Geoconnex, the Internet of Water's US water reference system
(`scripts/datasets/geoconnex.py`, workflow `dataset-geoconnex.yml`), sits
under `https://parquetry.geomermaids.com/geoconnex/latest/` in two folders.
`reference/` holds one file per reference layer with its full attributes:
852,673 mainstem rivers (head to outlet, length, drainage area, downstream
river) from the `ref_rivers` release, gages, dams and the aquifer layers
from reference.geoconnex.us, and HU02 to HU12 watersheds, public water
systems and EPA Level III ecoregions from Geoconnex's export. `providers/` holds one file per source
Geoconnex harvests (Water Quality Portal sites, USGS monitoring locations,
GNIS, state gages, aquatic barriers...), their columns unchanged.
Geoconnex publishes that export as one unsorted 3.9 GB file with row groups
of up to 416 MB; here each file is Hilbert sorted with a bbox covering and
row groups of at most 4 MiB, so a small bbox reads a few MB. CC0. The job
runs weekly and stops when neither the export nor the rivers release moved.

WorldPop's Global2 population estimates for 2025 (release R2025A,
constrained, 1 km), summed on H3 cells (`scripts/datasets/worldpop.py`,
workflow `dataset-worldpop.yml`), sit under
`https://parquetry.geomermaids.com/worldpop/R2025A/2025/`: one GeoParquet file
per country at H3 resolution 7 (about 5 km2) under `country=<ISO3>/`, a world
file at resolution 5, and one PMTiles archive (resolutions 3 to 7 by zoom):
253 country files, 11.5 million cells, 1.3 GB; the world file 51 MB; the
tiles 1.3 GB. 8.2 billion people, 844 million aged 65 and over.
Columns: `population`, `pop_0_14`, `pop_15_64`, `pop_65_plus`, `pop_80_plus`,
`female`, `male`, the cell's `area_km2` and centre. Each 1 km pixel goes to
the cell holding its centre, so totals are WorldPop's, checked band by band
against the 61 source rasters. Countries are GAUL 2024 `iso3_code` (disputed
areas keep GAUL's x codes), so the files join `gaul/`. CC BY 4.0, cite
Bondarenko et al. 2025, doi:10.5258/SOTON/WP00846. WorldPop's server ignores
Range requests and is slow per connection: the build downloads eight rasters
at a time and deletes each once counted. Portolan catalog at
`https://parquetry.geomermaids.com/worldpop/catalog/catalog.json`
(`scripts/datasets/worldpop_catalog.py`).

NCES school locations (`scripts/datasets/schools.py`, workflow
`dataset-schools.yml`) sit under `https://parquetry.geomermaids.com/schools/latest/`:
one GeoParquet file and one PMTiles archive per survey, each its latest school
year: `public.parquet` (102,178 public schools, Common Core of Data 2024-25,
key `NCESSCH`), `private.parquet` (22,510, Private School Survey 2023-24, key
`PPIN`) and `postsecondary.parquet` (6,438, IPEDS 2025-26, key `UNITID`). These
are NCES's EDGE geocodes: the point, the address and the county, CBSA,
congressional and legislative districts and locale NCES assigns from it, columns
as its record layouts name them; enrollment and grades are in the survey files
the ids join. The build checks rows, keys and coordinates against each shapefile
and counts the points whose state FIPS differs from the TIGER/Line state they
fall in, and the public schools whose `LEAID` joins a TIGER/Line school district
`GEOID` (89%: charter, state-run and regional agencies have no district polygon).
NCES names files by school year, so the monthly upstream check fails when the
page lists a newer year rather than rebuilding silently. Public domain. Portolan
catalog at `https://parquetry.geomermaids.com/schools/catalog/catalog.json`
(`scripts/datasets/schools_catalog.py`).

The list of repositories GeoPQ Workbench shows under File > Repositories
is `meta/repositories.json`, published to
`https://parquetry.geomermaids.com/meta/repositories.json` by `meta.yml` when
it changes on main. The app reads it at start-up, so adding, renaming or
moving a dataset is an edit to that file, not an app release.

## Requirements

- Python ≥ 3.12
- [`osmium-tool`](https://osmcode.org/osmium-tool/) (`apt install osmium-tool` or `brew install osmium-tool`)
- Python deps: `uv sync --project scripts` (project metadata lives under `scripts/` so Cloudflare Pages doesn't auto-detect a Python build at the repo root)

## Output layout

`out/country=<CC>/state=<ISO3166-2>/<theme>.parquet`, with a `_manifest.json` per admin region. `country` is derived from the ISO3166-2 prefix (e.g. `US-NY` → `US`, `CA-ON` → `CA`), so mixed-country input works without config changes.

## Quick start

```bash
# Smoke test: one small state, one theme
python3 scripts/pipeline.py \
    --source-pbf data/us-northeast-latest.osm.pbf \
    --states-geojson data/us_states.geojson \
    --out-dir out/ \
    --states US-RI \
    --themes buildings

# Validate
gpio check all out/country=US/state=US-RI/buildings.parquet
```

See `scripts/pipeline.py --help` for all flags.

## Publishing

`scripts/publish.py` uploads a pipeline output directory to an S3-compatible remote (Cloudflare R2, MinIO, AWS S3) by replacing `latest/`, and maintains a `snapshots.json` (`latest/` first, then the monthly snapshots) + `ATTRIBUTION.txt` at the dataset prefix. Requires `rclone` configured with a remote named `parquetry` (or pass `--remote <name>:<bucket>[/<prefix>]`).

```bash
python3 scripts/publish.py               # uploads out/ to parquetry:parquetry/osm/latest/
python3 scripts/publish.py --dry-run     # preview
```

Publishing is split in two stages so several machines can build parts of the same build:

- `--stage upload` copies `out/` into `<remote>/_staging/<date>/`. Additive: each caller uploads its own regions.
- `--stage finalize` checks the staging folder is complete (every region in `data/admin_regions.geojson` has a manifest listing all 16 themes with no failures, and every claimed parquet exists), then syncs `latest/`, writes `ATTRIBUTION.txt` and writes `snapshots.json`. It refuses a date older than the published one. Nothing goes live until this passes.

The default (`--stage all`) does both, which is what a single-machine run wants.

## Deploying the Workers

The seven Workers (`api/`, `files/`, `site/`, `catalog-site/`, `census/`, `gmwid/`, `nfhl/`) deploy with the Cloudflare CLI, `cf`. Each folder has a `cloudflare.config.ts` (name, entry point, R2 binding, custom domain) and, for the static sites, a `wrangler.config.ts` holding the assets folder; `cf` builds with the Wrangler bundler pinned in the folder's `package.json`.

```bash
(cd nfhl && npm ci && cf deploy)
```

`catalog-site/` runs `build.sh` first (see above). `site/` keeps a `wrangler.jsonc` too: Cloudflare's Git integration builds that Worker on every push with Wrangler, which doesn't read `cloudflare.config.ts`.

## Nightly build on GitHub Actions

`.github/workflows/nightly.yml` runs the whole pipeline on hosted runners, no server needed:

1. `plan` reads `data/admin_regions.geojson` and resolves every region to the most specific Geofabrik extract via Geofabrik's index (`scripts/plan.py`). Today that is one job per US state / Canadian province and one job for Mexico's 32 states, plus one `us-boundaries` job: a per-state Geofabrik extract cuts the administrative relations that touch the state edge (the state itself, border counties and towns, issue #5), so the `boundaries` theme of the fifty states and DC is built from the US country extract instead, with the boundary relations filtered out of the 12 GB download first and the clip completing boundary relations (`--complete-relations multipolygon,boundary`). Those state jobs skip the theme; Puerto Rico and the US Virgin Islands are not in Geofabrik's US file and keep building it from their own extracts. Alaska's state relation is the one that still does not assemble.
2. `build` (matrix, up to 20 in parallel) gets its extract, runs `pipeline.py` with the admin polygon so the clip semantics are unchanged, validates locally, and uploads its regions with `publish.py --stage upload`. The boundaries job uploads its manifests as `_manifest.boundaries.json` fragments beside the state jobs' manifests.
   The extract is kept between runs in the private R2 bucket `parquetry-state` (`osm/<job id>.osm.pbf`) and brought up to date with Geofabrik's daily diffs (`scripts/source_pbf.sh`, pyosmium-up-to-date): a few MB per region instead of 31.6 GB a night, at Geofabrik's request after its 200 GB per three days limit blocked shared runner addresses (2026-11-20). A missing, unreadable or stale copy is downloaded whole with `scripts/fetch_pbf.sh`. The block is per address and total (a blocked runner cannot even read `updates/state.txt`), so when Geofabrik refuses both the diffs and the download, the job builds from the kept copy if it is at most 7 days old, with a warning in the run.
3. `finalize` runs only if every build job succeeded: `publish.py --stage finalize` folds the manifest fragments into each region's `_manifest.json`, checks completeness, syncs `latest/`, then remote validation and `prune.py --execute`, which keeps the first build of each month as an immutable `<YYYY-MM-DD>/` snapshot, deletes snapshots past 12 months and clears `_staging/`.
4. `notify` posts a recap to ntfy.sh when `NTFY_TOPIC` is set.

Setup:

- `data/admin_regions.geojson` is too large for git (114 MB), so it is hosted at `https://parquetry.geomermaids.com/meta/admin_regions.geojson` and the repository variable `ADMIN_REGIONS_URL` points there. Update it with `rclone copyto data/admin_regions.geojson parquetry:parquetry/meta/admin_regions.geojson --header-upload "Cache-Control: public, max-age=300"`. `meta/` sits at the bucket root, not under `osm/`: it is a shared place for cross-dataset files rather than one dataset's.
- Repository secrets: `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`, `R2_ENDPOINT` (`https://<account-id>.r2.cloudflarestorage.com`). Optional: `NTFY_TOPIC`.
- rclone is configured from those secrets through `RCLONE_CONFIG_PARQUETRY_*` environment variables, so no config file is stored anywhere.

Manual runs (`workflow_dispatch`) accept a build date, a region subset (`states: US-RI US-VT`, which skips finalize so a partial upload never goes live), and a switch to disable upload. Use "Re-run failed jobs" on a failed nightly: successful uploads are kept in the staging folder, so the re-run completes it and finalize follows. A staging folder that never completes is deleted by the next successful run.

## Data

Source PBFs and admin-region polygons are not tracked — download separately into `data/`:

- Source PBF: pick a Geofabrik regional extract, e.g. North America: https://download.geofabrik.de/north-america-latest.osm.pbf (~14 GB), or the smaller us-northeast: https://download.geofabrik.de/north-america/us-northeast-latest.osm.pbf (~1.6 GB).
- Admin-region GeoJSON: OSM-derived FeatureCollection with `ISO3166-2` (e.g. `US-NY`, `CA-ON`) and `name` in feature properties. One file can mix countries.
