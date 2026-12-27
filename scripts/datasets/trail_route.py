"""
A long-distance trail as one route with official miles, for the trail
datasets on the shared ArcGIS engine (appalachian_trail.py,
pacific_crest_trail.py, continental_divide_trail.py).

A trail's centerline, as its stewards publish it, is rarely one line: the
Appalachian Trail's comes in 3,027 segments with 35 breaks of up to 3.8 m, a
stray piece, a closed loop, in no order and drawn either way; the Continental
Divide Trail's mixes alternates into its sections. The route is the
centerline's rows chosen by `line_where`, their ends joined, strays left out,
ordered and drawn from the southern end, and cut at each official mile marker
(the rows chosen by `markers_where`), so every row's ends carry the official
miles and the miles in between are interpolated. A facility's trail mile is
the route mile of the nearest point on the trail.

Both steps run as arcgis_layers.Profile.derive steps, on the loaded rows of
one published layer: the route folds the centerline and the markers into its
sources (as `category`), so either moving rebuilds it. A trail passes them
as functools.partial(derive_route, TRAIL): a partial of module functions
over a dataclass pickles for the build's worker processes.
"""

from __future__ import annotations

import bisect
import json
import math
import sys
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from datasets.massgis import BBOX  # noqa: E402


@dataclass(frozen=True)
class Trail:
    crs: str                # the dataset's CRS (lon/lat)
    public: str             # where the dataset is published
    start: str              # the southern end, e.g. "Springer Mountain, Georgia"
    end: str                # the northern end
    miles: str              # e.g. "official A.T. miles"
    markers: str            # who sets the miles, e.g. "ATC's half-mile points"
    line_where: str         # SQL on src: the centerline rows
    markers_where: str      # SQL on src: the mile markers on that route
    mile_column: str        # the markers' official mile
    keep: tuple[str, ...]   # the centerline columns kept on the route
    route: str = "trail/route.parquet"   # the route, under `public` or the build's out dir


# Ends of separate pieces closer than this are joined (the widest break of
# the Appalachian Trail's centerline, in Connecticut, is 3.8 m).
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
    # A short closed loop is a digitising slip (a 1 m loop in the A.T.'s
    # OBJECTID 3035, at Lehigh Gap): left out, like a stray piece.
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


# The official mile markers calibrate the route's miles: a marker further
# than this from the route, or out of order along it, is not used.
POINT_M = 100.0
# Fewer markers kept than this share: the miles stay as measured.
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


# Grid cells (degrees) indexing a long segment's vertices for locate(): a
# marker looks only at the sub-segments near it (the PCT's centerline is one
# segment of 1.2 million vertices).
CELL = 0.01


def grid(cs: list[list[float]]) -> dict[tuple[int, int], list[int]]:
    """Sub-segment i (vertices i, i+1) under each cell its ends fall in."""
    g: dict[tuple[int, int], list[int]] = {}
    for i, (a, b) in enumerate(zip(cs, cs[1:])):
        for c in {(int(a[0] // CELL), int(a[1] // CELL)), (int(b[0] // CELL), int(b[1] // CELL))}:
            g.setdefault(c, []).append(i)
    return g


def locate(cs: list[list[float]], cum: list[float], pt: tuple[float, float],
           index: dict | None = None) -> float:
    """Metres along a line to the point on it nearest pt (planar, in a local
    frame scaled to metres). With a grid index, only the sub-segments in the
    3 x 3 cells around pt (and all of them if none is there)."""
    k = math.cos(math.radians(pt[1]))
    subs = range(len(cs) - 1)
    if index is not None:
        cx, cy = int(pt[0] // CELL), int(pt[1] // CELL)
        near = sorted({i for dx in (-1, 0, 1) for dy in (-1, 0, 1) for i in index.get((cx + dx, cy + dy), ())})
        subs = near or subs
    best = (math.inf, 0.0)
    for i in subs:
        a, b = cs[i], cs[i + 1]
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


def derive_route(t: Trail, con, out: Path) -> dict:
    """The centerline's and the markers' rows -> the route: the `keep`
    columns, seq, length_m (on the ellipsoid), and mile_from and mile_to in
    official miles from the southern end; as measured, uncut, if the markers
    do not fit."""
    keep = ", ".join(f'"{c}"' for c in t.keep)
    rows = con.execute(f"""
        SELECT {keep}, ST_AsGeoJSON(d.geom)
        FROM src, unnest(ST_Dump(geometry)) AS t(d)
        WHERE {t.line_where}""").fetchall()
    # A segment's id is its row: the parts of one row share its columns.
    attrs = {}
    segments = []
    for r in rows:
        key = tuple(r[:-1])
        attrs.setdefault(key, len(attrs))
        segments.append((attrs[key], json.loads(r[-1])["coordinates"]))
    values = {i: k for k, i in attrs.items()}
    route = route_segments(segments)
    cums = [along(cs) for _, cs in route]
    starts = [0.0]
    for c in cums:
        starts.append(starts[-1] + c[-1])
    measured_total = starts[-1]
    # Each marker: its nearest segment, then its place along it.
    con.execute("CREATE OR REPLACE TEMP TABLE route_wkt (k INTEGER, wkt VARCHAR)")
    con.executemany("INSERT INTO route_wkt VALUES (?, ?)", [
        (k, "LINESTRING(" + ", ".join(f"{x!r} {y!r}" for x, y, *_ in cs) + ")")
        for k, (_, cs) in enumerate(route)])
    n_points = con.execute(f"SELECT count(*) FROM src WHERE {t.markers_where}").fetchone()[0]
    near = con.execute(f"""
        WITH r AS (SELECT k, ST_Transform(ST_GeomFromText(wkt), '{t.crs}', 'EPSG:5070',
                                          always_xy := true) AS g FROM route_wkt),
             p AS (SELECT "{t.mile_column}" AS official, ST_X(geometry) AS x, ST_Y(geometry) AS y,
                          ST_Transform(geometry, '{t.crs}', 'EPSG:5070', always_xy := true) AS g
                   FROM src WHERE {t.markers_where})
        SELECT official, any_value(x), any_value(y), arg_min(r.k, ST_Distance(p.g, r.g))
        FROM p JOIN r ON ST_DWithin(p.g, r.g, {POINT_M})
        GROUP BY official ORDER BY official""").fetchall()
    con.execute("DROP TABLE route_wkt")
    anchors = [(0.0, 0.0)]
    indexes: dict[int, dict] = {}
    for official, x, y, k in near:
        if len(route[k][1]) > 2000 and k not in indexes:
            indexes[k] = grid(route[k][1])
        at = starts[k] + locate(route[k][1], cums[k], (x, y), indexes.get(k))
        if at > anchors[-1][0] and official > anchors[-1][1]:
            anchors.append((at, float(official)))
    kept = len(anchors) - 1
    calibrated = n_points > 0 and kept >= POINTS_SHARE * n_points
    how = (f"{kept:,} of {n_points:,} markers used" if n_points else "no mile markers read")
    xs = [x for x, _ in anchors]

    def official(x: float) -> float:
        if not calibrated:
            return x / METRES_PER_MILE
        i = max(1, min(len(xs) - 1, bisect.bisect_left(xs, x)))
        (x0, y0), (x1, y1) = anchors[i - 1], anchors[i]
        return y0 + (x - x0) * (y1 - y0) / (x1 - x0)
    # Cut each segment at the markers inside it (not within a metre of its
    # ends).
    out_rows, seq = [], 0
    for k, (i, cs) in enumerate(route):
        s0, length = starts[k], cums[k][-1]
        inner = [x - s0 for x in xs[1:] if s0 + 1 < x < s0 + length - 1] if calibrated else []
        bounds = [0.0] + inner + [length]
        for (a, b), piece in zip(zip(bounds, bounds[1:]), cut(cs, cums[k], inner)):
            seq += 1
            out_rows.append((*values[i], seq, b - a, official(s0 + a), official(s0 + b),
                             "LINESTRING(" + ", ".join(f"{x!r} {y!r}" for x, y, *_ in piece) + ")"))
    types = dict(con.execute("SELECT column_name, column_type FROM (DESCRIBE src)").fetchall())
    cols = ", ".join(f'"{c}" {types[c]}' for c in t.keep)
    con.execute(f"""CREATE OR REPLACE TEMP TABLE route ({cols}, seq INTEGER,
        length_m DOUBLE, mile_from DOUBLE, mile_to DOUBLE, wkt VARCHAR)""")
    con.executemany(f"INSERT INTO route VALUES ({', '.join('?' * (len(t.keep) + 5))})", out_rows)
    con.execute(f"""CREATE OR REPLACE TEMP TABLE src AS
        SELECT *, {BBOX} FROM (
            SELECT {keep}, seq, round(length_m, 1) AS length_m,
                   round(mile_from, 4) AS mile_from, round(mile_to, 4) AS mile_to,
                   ST_SetCRS(ST_GeomFromText(wkt), '{t.crs}') AS geometry
            FROM route)""")
    con.execute("DROP TABLE route")
    total = out_rows[-1][-2]
    left = len(segments) - len(route)
    print(f"  route: {len(route):,} segments in {len(out_rows):,} rows, "
          f"{measured_total / METRES_PER_MILE:,.1f} miles measured, "
          f"{total:,.1f} {'official' if calibrated else 'measured'} ({how})"
          + (f", {left} stray piece(s) left out" if left else ""))
    if calibrated:
        miles_text = (f"in {t.miles}: the segments are cut at {t.markers} ({how}), so a row's "
                      f"ends carry the official miles and the miles in between are interpolated "
                      f"({total:,.1f} miles in all; length_m is each row's length on the "
                      f"ellipsoid, {measured_total / METRES_PER_MILE:,.1f} miles for the whole "
                      f"GIS line)")
    else:
        miles_text = (f"as measured on the ellipsoid ({total:,.1f} miles; {t.markers} could not "
                      f"be used: {how})")
    kept_cols = " and ".join(t.keep)
    return {
        "description": (
            f"The trail as one route, from {t.start}, to {t.end}: the centerline's segments, "
            f"their ends joined (breaks of up to {SNAP_M:g} m closed), ordered and drawn north, "
            f"each row with the miles it starts and ends at, {miles_text}. {kept_cols} are the "
            f"centerline's, to join its attributes. "
            f"ST_LineMerge(ST_Collect(list(geometry ORDER BY seq))) gives one line."),
        "changes": (f"Computed here from the centerline and {t.markers}: {kept_cols} kept, seq, "
                    f"length_m, mile_from and mile_to added, segment ends joined, segments cut "
                    f"at the mile markers"),
        "columns_added": ["seq", "length_m", "mile_from", "mile_to"],
    }


def derive_trail_mile(t: Trail, con, out: Path) -> dict:
    """A facility's trail mile: the route mile of the nearest point on the
    trail, and its distance from it in metres."""
    local = out / t.route
    route = str(local) if local.exists() else f"{t.public}/{t.route}"
    con.execute(f"""CREATE OR REPLACE TEMP TABLE rt AS
        SELECT mile_from, mile_to,
               ST_Transform(geometry, '{t.crs}', 'EPSG:5070', always_xy := true) AS g
        FROM read_parquet('{route}')""")
    con.execute(f"""CREATE OR REPLACE TEMP TABLE src AS
        WITH pts AS (
            SELECT row_number() OVER () AS rid_,
                   ST_Transform(ST_Centroid(geometry), '{t.crs}', 'EPSG:5070', always_xy := true) AS p_,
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
    return {"changes": (f"Columns and values unchanged but for two added here: trail_mile (the "
                        f"route mile, {t.miles} from {t.start.split(',')[0]}, of the nearest "
                        f"point on the trail) and trail_offset_m (the distance to it, in metres)"),
            "columns_added": ["trail_mile", "trail_offset_m"]}
