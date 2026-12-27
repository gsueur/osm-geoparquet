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

import bisect
import json
import math
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from datasets import arcgis_layers  # noqa: E402
from datasets.massgis import BBOX  # noqa: E402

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


# ---------- the route and trail miles ----------
#
# NPS's centerline covers the whole trail, but in 3,027 segments that do not
# form one line: 35 breaks (most under a centimetre, the widest 3.8 m, in
# Connecticut), a 1 m stray piece 7 m off the trail near Bland, Virginia, a
# 1 m closed loop at Lehigh Gap, and segments in no order, drawn either way. The route is the same segments,
# their ends joined, ordered and drawn from Springer Mountain to Katahdin,
# each with the miles it starts and ends at, in official A.T. miles through
# ATC's half-mile points. A facility's trail mile is measured along it.

# Ends of separate pieces closer than this are joined (the widest break, in
# Connecticut, is 3.8 m).
SNAP_M = 5.0
# A piece shorter than this joined to nothing is a stray, left out.
STRAY_M = 10.0
METRES_PER_MILE = 1609.344


def metres(a: tuple[float, float], b: tuple[float, float]) -> float:
    """Distance between two lon/lat points close together, in metres
    (equirectangular: exact enough under a few hundred metres)."""
    lat = math.radians((a[1] + b[1]) / 2)
    return math.hypot((b[0] - a[0]) * 111_320 * math.cos(lat), (b[1] - a[1]) * 110_574)


def route_segments(segments: list[tuple[int, list[list[float]]]]) -> list[tuple[int, list[list[float]]]]:
    """(id, lon/lat coordinates) segments in any order and direction -> the
    same, ordered and oriented from the southern end, each starting exactly
    where the previous one ends. Fails when they do not make one path."""
    # A short closed loop is a digitising slip (a 1 m loop in OBJECTID 3035,
    # at Lehigh Gap): left out, like a stray piece.
    segments = [(i, cs) for i, cs in segments
                if not (cs[0] == cs[-1] and sum(metres(a, b) for a, b in zip(cs, cs[1:])) < STRAY_M)]
    # Ends matched to the millimetre are one node.
    def key(c: list[float]) -> tuple[float, float]:
        return (round(c[0], 8), round(c[1], 8))
    adj: dict[tuple, list[tuple[int, int]]] = {}   # node -> [(segment index, which end)]
    for i, (_, cs) in enumerate(segments):
        for end in (0, 1):
            adj.setdefault(key(cs[0 if end == 0 else -1]), []).append((i, end))
    # Pieces: segments connected through shared nodes.
    piece = list(range(len(segments)))

    def find(i: int) -> int:
        while piece[i] != i:
            piece[i] = piece[piece[i]]
            i = piece[i]
        return i
    for ends in adj.values():
        for (i, _), (j, _) in zip(ends, ends[1:]):
            piece[find(i)] = find(j)
    # Join each loose end to the nearest loose end of another piece.
    loose = [n for n, ends in adj.items() if len(ends) == 1]
    alias: dict[tuple, tuple] = {}
    for n in loose:
        if n in alias:
            continue
        here = find(adj[n][0][0])
        best = min(((metres(n, m), m) for m in loose
                    if m != n and m not in alias and find(adj[m][0][0]) != here),
                   default=(math.inf, None))
        if best[0] <= SNAP_M:
            alias[best[1]] = n
            piece[find(adj[best[1]][0][0])] = here
    # Strays: pieces still joined to nothing, and short.
    length: dict[int, float] = {}
    for i, (_, cs) in enumerate(segments):
        length[find(i)] = length.get(find(i), 0) + sum(metres(a, b) for a, b in zip(cs, cs[1:]))
    main = max(length, key=length.get)
    stray = {r for r in length if r != main}
    if any(length[r] >= STRAY_M for r in stray):
        sys.exit(f"the centerline is not one path: {len(stray)} pieces apart, "
                 f"{max(length[r] for r in stray):,.0f} m the longest")
    keep = [i for i in range(len(segments)) if find(i) == main]
    node = {}
    for i in keep:
        for end in (0, 1):
            n = key(segments[i][1][0 if end == 0 else -1])
            node[(i, end)] = alias.get(n, n)
    graph: dict[tuple, list[tuple[int, int]]] = {}
    for (i, end), n in node.items():
        graph.setdefault(n, []).append((i, end))
    if any(len(v) > 2 for v in graph.values()):
        sys.exit("the centerline branches: a node joins more than two segments")
    ends = [n for n, v in graph.items() if len(v) == 1]
    if len(ends) != 2:
        sys.exit(f"the centerline has {len(ends)} ends, not 2")
    # Walk from the southern end (Springer Mountain).
    at = min(ends, key=lambda n: n[1])
    out, used = [], set()
    prev_end = None
    while True:
        nxt = [(i, end) for i, end in graph[at] if i not in used]
        if not nxt:
            break
        i, end = nxt[0]
        used.add(i)
        cs = segments[i][1] if end == 0 else segments[i][1][::-1]
        cs = [list(c) for c in cs]
        if prev_end is not None:
            cs[0] = prev_end           # joined ends: the same point
        out.append((segments[i][0], cs))
        prev_end = cs[-1]
        at = node[(i, 1 - end)]
    if len(used) != len(keep):
        sys.exit(f"the walk covered {len(used)} of {len(keep)} segments")
    return out


# ATC's half-mile points calibrate the route's miles: a point further than
# this from the route, or out of order along it, is not used.
POINT_M = 100.0
# Fewer points kept than this share: the miles stay as measured.
POINTS_SHARE = 0.9
# GRS80, NAD83's ellipsoid.
A, E2 = 6_378_137.0, 0.00669438002290


def step_m(a: list[float], b: list[float]) -> float:
    """Length of a short lon/lat step on the ellipsoid, in metres, from the
    local radii of curvature (exact enough for vertices metres apart)."""
    lat = math.radians((a[1] + b[1]) / 2)
    w = 1 - E2 * math.sin(lat) ** 2
    n = A / math.sqrt(w)
    m = A * (1 - E2) / w ** 1.5
    return math.hypot(math.radians(b[0] - a[0]) * n * math.cos(lat), math.radians(b[1] - a[1]) * m)


def along(cs: list[list[float]]) -> list[float]:
    """Metres from the first vertex to each vertex."""
    out = [0.0]
    for a, b in zip(cs, cs[1:]):
        out.append(out[-1] + step_m(a, b))
    return out


def locate(cs: list[list[float]], cum: list[float], pt: tuple[float, float]) -> float:
    """Metres along a line to the point on it nearest pt (planar, in a local
    frame scaled to metres)."""
    k = math.cos(math.radians(pt[1]))
    best = (math.inf, 0.0)
    for i, (a, b) in enumerate(zip(cs, cs[1:])):
        ax, ay, bx, by = a[0] * k, a[1], b[0] * k, b[1]
        px, py = pt[0] * k, pt[1]
        dx, dy = bx - ax, by - ay
        t = 0.0 if dx == dy == 0 else max(0.0, min(1.0, ((px - ax) * dx + (py - ay) * dy) / (dx * dx + dy * dy)))
        d = (ax + t * dx - px) ** 2 + (ay + t * dy - py) ** 2
        if d < best[0]:
            best = (d, cum[i] + t * (cum[i + 1] - cum[i]))
    return best[1]


def cut(cs: list[list[float]], cum: list[float], at: list[float]) -> list[list[list[float]]]:
    """A line cut at the given metres along it (ascending, inside it): the
    pieces share their end points exactly."""
    pieces, cur, i = [], [cs[0]], 0
    for x in at:
        while cum[i + 1] < x:
            i += 1
            cur.append(cs[i])
        t = (x - cum[i]) / (cum[i + 1] - cum[i]) if cum[i + 1] > cum[i] else 0.0
        p = [cs[i][0] + t * (cs[i + 1][0] - cs[i][0]), cs[i][1] + t * (cs[i + 1][1] - cs[i][1])]
        cur.append(p)
        pieces.append(cur)
        cur = [p]
    pieces.append(cur + cs[i + 1:])
    return pieces


def derive_route(con, out: Path) -> dict:
    """The centerline's rows (and ATC's half-mile points, folded in as
    `category`) -> the route: OBJECTID (NPS's segment), the trail club, seq,
    length_m (on the ellipsoid), and mile_from and mile_to in official A.T.
    miles from Springer Mountain. The segments are cut at each half-mile
    point, so a row's ends carry ATC's miles; as measured, uncut, if the
    points do not fit."""
    rows = con.execute("""
        SELECT "OBJECTID", "Trail_Club", ST_AsGeoJSON(d.geom)
        FROM src, unnest(ST_Dump(geometry)) AS t(d)
        WHERE category = 'centerline'""").fetchall()
    club = {oid: c for oid, c, _ in rows}
    segments = [(oid, json.loads(g)["coordinates"]) for oid, _, g in rows]
    route = route_segments(segments)
    cums = [along(cs) for _, cs in route]
    starts = [0.0]
    for c in cums:
        starts.append(starts[-1] + c[-1])
    measured_total = starts[-1]
    # Each half-mile point: its nearest segment, then its place along it.
    con.execute("CREATE OR REPLACE TEMP TABLE route_wkt (k INTEGER, wkt VARCHAR)")
    con.executemany("INSERT INTO route_wkt VALUES (?, ?)", [
        (k, "LINESTRING(" + ", ".join(f"{x!r} {y!r}" for x, y in cs) + ")")
        for k, (_, cs) in enumerate(route)])
    n_points = con.execute("SELECT count(*) FROM src WHERE category = 'half_mile_points'").fetchone()[0]
    near = con.execute(f"""
        WITH r AS (SELECT k, ST_Transform(ST_GeomFromText(wkt), '{CRS}', 'EPSG:5070',
                                          always_xy := true) AS g FROM route_wkt),
             p AS (SELECT "Measure" AS official, ST_X(geometry) AS x, ST_Y(geometry) AS y,
                          ST_Transform(geometry, '{CRS}', 'EPSG:5070', always_xy := true) AS g
                   FROM src WHERE category = 'half_mile_points')
        SELECT official, any_value(x), any_value(y), arg_min(r.k, ST_Distance(p.g, r.g))
        FROM p JOIN r ON ST_DWithin(p.g, r.g, {POINT_M})
        GROUP BY official ORDER BY official""").fetchall()
    con.execute("DROP TABLE route_wkt")
    anchors = [(0.0, 0.0)]
    for official, x, y, k in near:
        at = starts[k] + locate(route[k][1], cums[k], (x, y))
        if at > anchors[-1][0] and official > anchors[-1][1]:
            anchors.append((at, float(official)))
    kept = len(anchors) - 1
    calibrated = n_points > 0 and kept >= POINTS_SHARE * n_points
    how = (f"{kept:,} of {n_points:,} half-mile points used" if n_points
           else "no half-mile points read")
    xs = [x for x, _ in anchors]

    def official(x: float) -> float:
        if not calibrated:
            return x / METRES_PER_MILE
        i = max(1, min(len(xs) - 1, bisect.bisect_left(xs, x)))
        (x0, y0), (x1, y1) = anchors[i - 1], anchors[i]
        return y0 + (x - x0) * (y1 - y0) / (x1 - x0)
    # Cut each segment at the half-mile points inside it (not within a metre
    # of its ends).
    out_rows, seq = [], 0
    for k, (oid, cs) in enumerate(route):
        s0, length = starts[k], cums[k][-1]
        inner = [x - s0 for x in xs[1:] if s0 + 1 < x < s0 + length - 1] if calibrated else []
        bounds = [0.0] + inner + [length]
        for (a, b), piece in zip(zip(bounds, bounds[1:]), cut(cs, cums[k], inner)):
            seq += 1
            out_rows.append((seq, oid, club[oid], b - a, official(s0 + a), official(s0 + b),
                             "LINESTRING(" + ", ".join(f"{x!r} {y!r}" for x, y in piece) + ")"))
    con.execute("""CREATE OR REPLACE TEMP TABLE route (seq INTEGER, oid INTEGER, club VARCHAR,
        length_m DOUBLE, mile_from DOUBLE, mile_to DOUBLE, wkt VARCHAR)""")
    con.executemany("INSERT INTO route VALUES (?, ?, ?, ?, ?, ?, ?)", out_rows)
    con.execute(f"""CREATE OR REPLACE TEMP TABLE src AS
        SELECT *, {BBOX} FROM (
            SELECT oid AS "OBJECTID", club AS "Trail_Club", seq,
                   round(length_m, 1) AS length_m,
                   round(mile_from, 4) AS mile_from, round(mile_to, 4) AS mile_to,
                   ST_SetCRS(ST_GeomFromText(wkt), '{CRS}') AS geometry
            FROM route)""")
    con.execute("DROP TABLE route")
    total = out_rows[-1][5]
    left = len(segments) - len(route)
    print(f"  route: {len(route):,} segments in {len(out_rows):,} rows, "
          f"{measured_total / METRES_PER_MILE:,.1f} miles measured, "
          f"{total:,.1f} {'official' if calibrated else 'measured'} ({how})"
          + (f", {left} stray piece(s) left out" if left else ""))
    if calibrated:
        miles_text = (f"in official A.T. miles: the segments are cut at ATC's half-mile points "
                      f"({how}), so a row's ends carry ATC's miles and the miles in between are "
                      f"interpolated ({total:,.1f} miles in all; length_m is each row's length "
                      f"on the ellipsoid, {measured_total / METRES_PER_MILE:,.1f} miles for "
                      f"the whole GIS line)")
    else:
        miles_text = (f"as measured on the ellipsoid ({total:,.1f} miles; ATC's official miles "
                      f"could not be used: {how}), about 1.5% short of the trail's official "
                      f"length")
    return {
        "description": (
            f"The Appalachian Trail as one route, from Springer Mountain, Georgia, to Katahdin, "
            f"Maine: NPS's centerline segments, their ends joined (breaks of up to {SNAP_M:g} m "
            f"closed), ordered and drawn north, each row with the miles it starts and ends at, "
            f"{miles_text}. OBJECTID is the centerline segment's, to join NPS's attributes. "
            f"ST_LineMerge(ST_Collect(list(geometry ORDER BY seq))) gives one line."),
        "changes": ("Computed here from NPS's centerline and ATC's half-mile points: OBJECTID "
                    "and Trail_Club kept, seq, length_m, mile_from and mile_to added, segment "
                    "ends joined, segments cut at the half-mile points"),
        "columns_added": ["seq", "length_m", "mile_from", "mile_to"],
    }


def derive_trail_mile(con, out: Path) -> dict:
    """A facility's trail mile: the route mile of the nearest point on the
    trail, and its distance from it in metres."""
    local = out / "trail" / "route.parquet"
    route = str(local) if local.exists() else f"{PUBLIC}/trail/route.parquet"
    con.execute(f"""CREATE OR REPLACE TEMP TABLE rt AS
        SELECT mile_from, mile_to,
               ST_Transform(geometry, '{CRS}', 'EPSG:5070', always_xy := true) AS g
        FROM read_parquet('{route}')""")
    con.execute(f"""CREATE OR REPLACE TEMP TABLE src AS
        WITH pts AS (
            SELECT row_number() OVER () AS rid_,
                   ST_Transform(ST_Centroid(geometry), '{CRS}', 'EPSG:5070', always_xy := true) AS p_,
                   *
            FROM src),
        best AS (
            SELECT rid_, arg_min(struct_pack(mf := mile_from, mt := mile_to, g := g),
                                 ST_Distance(p_, g)) AS b, min(ST_Distance(p_, g)) AS d
            FROM pts, rt GROUP BY rid_)
        SELECT pts.* EXCLUDE (rid_, p_, bbox),
               round(b.mf + ST_LineLocatePoint(b.g, p_) * (b.mt - b.mf), 2) AS trail_mile,
               round(d, 1) AS trail_offset_m,
               bbox
        FROM pts JOIN best USING (rid_)""")
    n, far = con.execute("SELECT count(*), count(*) FILTER (WHERE trail_offset_m > 1609) FROM src").fetchone()
    print(f"  trail miles: {n:,} features, {far} over a mile from the trail")
    return {"changes": ("Columns and values unchanged but for two added here: trail_mile (the "
                        "route mile, official A.T. miles from Springer Mountain, of the nearest "
                        "point on the trail) "
                        "and trail_offset_m (the distance to it, in metres)"),
            "columns_added": ["trail_mile", "trail_offset_m"]}


FACILITIES = ("shelters", "campsites", "privies", "parking", "vistas", "bridges")


PROFILE = arcgis_layers.Profile(
    name="appalachian-trail", public=PUBLIC, layers_csv=LAYERS_CSV, servers=SERVERS,
    themes=THEMES, colors=COLORS, outline=OUTLINE, outline_crs=CRS, theme_title=theme_title,
    attribution=attribution, crs=CRS,
    derive={"route": derive_route, **{f: derive_trail_mile for f in FACILITIES}})


def layers() -> list[dict]:
    return arcgis_layers.layers(PROFILE)


if __name__ == "__main__":
    arcgis_layers.main(PROFILE, __doc__)
