#!/usr/bin/env python3
"""The index built from a small catalog held here, offline: what each kind of
dataset becomes, what a search finds, and what stops a build."""

from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))
import catalog_index as ci  # noqa: E402
import catalog_root  # noqa: E402

PQ = "application/vnd.apache.parquet"
TIF = "image/tiff; application=geotiff; profile=cloud-optimized"


LAND_COVER = {"nlcd": "Annual land cover", "nlcd-change": "Annual land cover change"}


def child(href: str) -> dict:
    return {"rel": "child", "href": href}


def catalog(title: str, *hrefs: str) -> dict:
    return {"type": "Catalog", "title": title, "description": title, "links": [child(h) for h in hrefs]}


def collection(cid: str, title: str, assets: dict, description: str = "", links: tuple = (), **more) -> dict:
    return {"type": "Collection", "id": cid, "title": title, "description": description or title,
            "license": "other", "assets": assets, "links": [{"rel": "agents", "href": "./AGENTS.md"}, *links],
            "extent": {"spatial": {"bbox": [[-10, -10, 10, 10]]},
                       "temporal": {"interval": [["2026-01-01T00:00:00Z", None]]}}, **more}


def part(href: str, title: str) -> dict:
    return {"href": href, "title": title, "type": PQ, "roles": ["data"], "file:size": 10}


def pages() -> dict[str, dict]:
    root = {p: catalog_root.child_url(p).rsplit("/", 1)[0] for p in ("osm", "clc", "vt", "usgs-rasters", "gazetteer")}
    geo = {"table:primary_geometry": "geometry"}
    cols = [{"name": "geometry", "type": "geometry"}, {"name": "MAP", "type": "string"},
            {"name": "elevation", "type": "double"}, {"name": "TOWN_ID", "type": "string"}]
    return {
        f"{root['osm']}/catalog.json": catalog("OSM", "./roads/collection.json"),
        f"{root['osm']}/roads/collection.json": collection("roads", "Roads", {
            "data-us-nh": part("../../nh.parquet", "New Hampshire (US-NH)"),
            "data-us-nj": part("../../nj.parquet", "New Jersey (US-NJ)"),
            "data-us-nm": part("../../nm.parquet", "New Mexico (US-NM)"),
            "data-mx-oax": part("../../oax.parquet", "Oaxaca (MX-OAX)")},
            **geo, **{"partition:file_count": 4, "table:columns": cols[:1]}),
        f"{root['clc']}/catalog.json": catalog("Corine", "./clc_2018/collection.json"),
        f"{root['clc']}/clc_2018/collection.json": collection("clc_2018", "Land cover polygons", {
            "data": {"href": "../../clc.parquet", "type": PQ, "roles": ["data"], "file:size": 100},
            "data-fr": part("../../fr.parquet", "France (FR)"),
            "data-h3": part("../../h3.parquet", "Land cover on H3 cells")},
            **geo, **{"partition:file_count": 1, "table:columns": cols[:1]}),
        # A catalog below a catalog.
        f"{root['vt']}/catalog.json": catalog("Vermont", "./planning/catalog.json"),
        f"{root['vt']}/planning/catalog.json": catalog("Planning", "./zoning/collection.json"),
        f"{root['vt']}/planning/zoning/collection.json": collection("zoning", "Zoning Districts", {
            "data": {"href": "../../../zoning.parquet", "type": PQ, "roles": ["data"], "file:size": 7}},
            "The towns' zoning of the U.S. state. More of it.\n\nVCGI's layer, 12 rows, read from a server.",
            **geo, **{"table:columns": cols, "table:row_count": 12}),
        f"{root['usgs-rasters']}/catalog.json": catalog(
            "USGS", "./dem/collection.json", "./nlcd/collection.json", "./nlcd-change/collection.json"),
        **{f"{root['usgs-rasters']}/{i}/collection.json": collection(i, f"{t}, 1985 to 2024", {}, links=tuple(
            {"rel": "item", "href": f"./{y}/{y}.json"} for y in (1985, 1986, 2024)), item_assets={"data": {"type": TIF}})
            for i, t in LAND_COVER.items()},
        **{f"{root['usgs-rasters']}/{i}/{y}/{y}.json": {"type": "Feature", "id": str(y), "properties": {}, "assets": {
            "data": {"href": f"https://example.com/{i}-{y}.tif", "title": f"{t}, {y}", "type": TIF, "file:size": 5}}}
            for i, t in LAND_COVER.items() for y in (1985, 1986, 2024)},
        f"{root['usgs-rasters']}/dem/collection.json": collection("dem", "Elevation", {}, links=(
            {"rel": "item", "href": "./n01/n01.json"}, {"rel": "item", "href": "./n02/n02.json"}),
            item_assets={"data": {"type": TIF}}),
        **{f"{root['usgs-rasters']}/dem/{i}/{i}.json": {"type": "Feature", "id": i, "properties": {"proj:code": "EPSG:4269"},
                                                                 "assets": {
            "data": {"href": f"https://example.com/{i}.tif", "title": f"Tile {i}", "type": TIF, "file:size": 5}}}
            for i in ("n01", "n02")},
        f"{root['gazetteer']}/catalog.json": catalog("Gazetteers", "./a/collection.json", "./b/collection.json"),
        f"{root['gazetteer']}/a/collection.json": collection("census-2026-tract", "Tracts", {
            "data": {"href": "../../a.parquet", "type": PQ, "roles": ["data"]}}, **{"table:columns": cols[1:]}),
        f"{root['gazetteer']}/b/collection.json": collection("geonames", "GeoNames", {
            "data": {"href": "../../b.parquet", "type": PQ, "roles": ["data"]}}, **geo),
    }


def main() -> None:
    docs, before = pages(), set()
    prefixes = ["osm", "clc", "vt", "usgs-rasters", "gazetteer"]
    ci.fetch = lambda url, stamp: docs[url]
    ci.published = lambda: before
    catalog_root.DATASETS = [d for d in catalog_root.DATASETS if d[0] in prefixes]
    ci.COVERS = {p: ci.COVERS[p] for p in prefixes}

    def refused(why: str) -> None:
        try:
            ci.build(Path(tmp) / "no", allow_drop=False)
        except (SystemExit, KeyError) as e:
            assert why in str(e), f"stopped for another reason: {e}"
            assert not (Path(tmp) / "no").exists(), "refused, and yet written"
        else:
            raise AssertionError(f"not refused: {why}")

    with tempfile.TemporaryDirectory() as tmp:
        tree = Path(tmp) / "index"
        ci.build(tree, allow_drop=False)
        con = duckdb.connect()
        got = {r[0]: r[1:] for r in con.execute(
            f"SELECT ref, kind, covers, n_parts, about, theme, file, crs FROM '{tree}/datasets.parquet'").fetchall()}
        assert set(got) == {"osm/roads", "clc/clc_2018", "vt/zoning", "usgs-rasters/dem", "usgs-rasters/nlcd", "usgs-rasters/nlcd-change",
                            "gazetteer/census-2026-tract", "gazetteer/geonames"}, got
        assert got["vt/zoning"][:5] == ("vector", "Vermont, United States", 0,
                                        "The towns' zoning of the U.S. state. More of it.", "Planning"), got["vt/zoning"]
        assert got["vt/zoning"][5].endswith("/vt/zoning.parquet"), got["vt/zoning"][5]
        assert got["usgs-rasters/dem"][0] == "raster" and got["usgs-rasters/dem"][2] == 2
        assert got["usgs-rasters/dem"][6] == "EPSG:4269" and got["usgs-rasters/nlcd"][6] is None
        assert got["gazetteer/census-2026-tract"][:2] == ("table", "United States")
        assert got["gazetteer/geonames"][1] == "World"
        assert got["clc/clc_2018"][2] == 1, "the H3 file is not a country"
        parts = con.execute(f"SELECT place, file FROM '{tree}/parts.parquet'").fetchall()
        assert ("Tile n02", "https://example.com/n02.tif") in parts and len(parts) == 13, parts
        doc = json.loads((tree / "datasets.json").read_text())
        assert len(doc["datasets"]) == 8 and len(doc["catalogs"]) == 5
        assert "_expected" not in json.dumps(doc) and "_section" not in json.dumps(doc)

        def first(q: str) -> tuple:
            hit = ci.search(tree, q)
            return (hit[0][1]["ref"], [p["title"] for p in hit[0][2]], hit[0][3]) if hit else ()
        assert first("OSM roads New Mexico") == ("osm/roads", ["New Mexico (US-NM)"], [])
        assert first("roads Oaxaca") == ("osm/roads", ["Oaxaca (MX-OAX)"], [])
        assert first("Vermont zoning")[0] == "vt/zoning"
        assert first("zoning Atlantis")[2] == ["Atlantis"], "a word not found is named"
        assert first("unicorns Vermont") == (), "the right place alone is no answer"
        assert first("map")[0] in ("vt/zoning", "gazetteer/census-2026-tract"), "a column named MAP"
        assert first("elevation")[0] == "usgs-rasters/dem", "the subject before a column of that name"
        assert first("Annual land cover 2024") == ("usgs-rasters/nlcd", ["Annual land cover, 2024"], [])
        assert first("elevation n02")[1] == ["Tile n02"]
        assert first("TOWN_ID")[0] in ("vt/zoning", "gazetteer/census-2026-tract")
        assert first("the") == ()

        # What stops a build.
        roads = docs[catalog_root.child_url("osm").replace("catalog.json", "roads/collection.json")]
        roads["partition:file_count"] = 5
        refused("osm/roads: 4 parts, its catalog says 5")
        roads["partition:file_count"] = 4
        before |= set(got) | {f"vt/gone{i}" for i in range(3)}
        refused("vt: 3 of 4 datasets gone")
        before -= {"vt/gone1", "vt/gone2"}
        ci.build(tree, allow_drop=False)  # one retired layer goes through
        del docs[catalog_root.child_url("clc")]
        refused("clc")
    print("index test passed")


if __name__ == "__main__":
    main()
