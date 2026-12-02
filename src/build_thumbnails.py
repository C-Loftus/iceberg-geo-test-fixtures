"""Render a 3:2 PNG thumbnail for every fixture table: data/<table>/thumbnail.png.

Rows are read from each table's current snapshot (Iceberg metadata, manifests
and Parquet files in data/), turned into GeoJSON, and drawn by a running
chiitiler server (https://github.com/Kanahiro/chiitiler) through its /clip
endpoint. Start chiitiler first, then:

    uv run --with pyarrow --with fastavro --with shapely python -I src/build_thumbnails.py

build_catalog.py adds each thumbnail to its collection, so run it afterwards.

Each image is styled to show what its fixture tests:
  * snapshot tables: rows coloured by the snapshot that added them
  * hilbert_*: rows coloured by their position in the table, so Hilbert order
    shows up as smooth colour bands and the unsorted control as noise
  * CRS / geography tables: plain fills, framed on different regions

Most extents cross the antimeridian (Aleutians, Guam, American Samoa), so the
full bbox would frame the whole globe. Frames are chosen explicitly instead:
CONUS for national views (92-99.8% of features), and zoomed windows for two
tables so the cards look different side by side. Bboxes were computed with
the portolan-thumbnails skill's frame.py (3:2 in Web Mercator).
"""

import glob
import hashlib
import json
import os
import sys
import urllib.request

import fastavro
import pyarrow.parquet as pq
import shapely

DATA = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "data"))
WH = os.path.join(DATA, "warehouse", "fixtures")
CHIITILER = os.environ.get("CHIITILER_URL", "http://localhost:13579").rstrip("/")
SIZE = int(os.environ.get("THUMB_SIZE", "1024"))

CONUS = "-127.695000,19.461144,-64.005000,52.744789"
GREAT_LAKES = "-99.344464,37.017132,-69.655536,51.132694"  # centre -84.5,44.5 z5.6
ALASKA = "-181.688928,53.068651,-122.311072,71.000125"  # centre -152,63.4 z4.6

BATCH = ["#1f77b4", "#e8590c", "#2b8a3e", "#c2255c"]
RAMP = [0, "#440154", 0.25, "#3b528b", 0.5, "#21918c", 0.75, "#5ec962", 1, "#fde725"]

# table -> (bbox, colour mode, single colour)
TABLES = {
    "snapshots_basic": (CONUS, "batch", None),
    "snapshots_schema_evolution": (CONUS, "batch", None),
    "geometry_crs": (CONUS, "single", "#3b5bdb"),
    "geometry_default_crs": (GREAT_LAKES, "single", "#0c8599"),
    "geography": (ALASKA, "single", "#7048e8"),
    "hilbert_unsorted": (CONUS, "rank", None),
    "hilbert_sorted": (CONUS, "rank", None),
}


def local(url):
    i = url.index("/warehouse/")
    return DATA + url[i:]


def rows(t):
    """WKB geometries of the current snapshot, with the 0-based index of the
    snapshot that added each row and the row's position in scan order."""
    v = int(open(f"{WH}/{t}/metadata/version-hint.text").read())
    meta = json.load(open(f"{WH}/{t}/metadata/v{v}.metadata.json"))
    order = {s["snapshot-id"]: i for i, s in enumerate(meta["snapshots"])}
    snap = next(s for s in meta["snapshots"] if s["snapshot-id"] == meta["current-snapshot-id"])
    files = []
    for ml in fastavro.reader(open(local(snap["manifest-list"]), "rb")):
        for e in fastavro.reader(open(local(ml["manifest_path"]), "rb")):
            if e["status"] != 2:  # not DELETED
                added = e["snapshot_id"] or ml["added_snapshot_id"]
                files.append((order[added], local(e["data_file"]["file_path"])))
    files.sort()
    batches = sorted({b for b, _ in files})
    geoms, batch = [], []
    for b, f in files:
        g = pq.read_table(f, columns=["geometry"])["geometry"].to_pylist()
        geoms += g
        batch += [batches.index(b)] * len(g)
    return shapely.from_wkb(geoms), batch


def feature_collection(t):
    geoms, batch = rows(t)
    if shapely.get_type_id(geoms[0]) != 0:  # polygons: simplify for the render
        geoms = shapely.simplify(geoms, 0.01, preserve_topology=True)
    n = max(len(geoms) - 1, 1)
    feats = [
        {"type": "Feature", "geometry": json.loads(shapely.to_geojson(g)),
         "properties": {"batch": b, "rank": i / n}}
        for i, (g, b) in enumerate(zip(geoms, batch))
    ]
    point = shapely.get_type_id(geoms[0]) == 0
    return {"type": "FeatureCollection", "features": feats}, point


def colour(mode, single):
    if mode == "batch":
        return ["match", ["get", "batch"], 0, BATCH[0], 1, BATCH[1], 2, BATCH[2], BATCH[3]]
    if mode == "rank":
        return ["interpolate", ["linear"], ["get", "rank"], *RAMP]
    return single


def style(fc, point, mode, single, with_data=True):
    white = {"id": "background", "type": "background", "paint": {"background-color": "#ffffff"}}
    if not with_data:
        return {"version": 8, "sources": {}, "layers": [white]}
    c = colour(mode, single)
    if point:
        layers = [{"id": "pts", "type": "circle", "source": "d",
                   "paint": {"circle-color": c, "circle-radius": 1.8, "circle-opacity": 0.85}}]
    else:
        layers = [
            {"id": "fill", "type": "fill", "source": "d",
             "paint": {"fill-color": c, "fill-opacity": 0.45}},
            {"id": "line", "type": "line", "source": "d",
             "paint": {"line-color": "#ffffff" if mode == "batch" else c,
                       "line-width": 0.6, "line-opacity": 0.9}},
        ]
    return {"version": 8, "sources": {"d": {"type": "geojson", "data": fc}},
            "layers": [white] + layers}


def clip(st, bbox, size):
    req = urllib.request.Request(
        f"{CHIITILER}/clip.png?bbox={bbox}&size={size}",
        data=json.dumps({"style": st}).encode(),
        headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=300) as r:
        return r.read()


def main():
    only = set(sys.argv[1:])
    for t, (bbox, mode, single) in TABLES.items():
        if only and t not in only:
            continue
        fc, point = feature_collection(t)
        img = clip(style(fc, point, mode, single), bbox, SIZE)
        # Gate: a small render with data must differ from the blank background.
        probe = clip(style(fc, point, mode, single), bbox, 256)
        blank = clip(style(fc, point, mode, single, with_data=False), bbox, 256)
        if hashlib.sha256(probe).digest() == hashlib.sha256(blank).digest():
            sys.exit(f"{t}: rendered no data in bbox {bbox}")
        os.makedirs(f"{DATA}/{t}", exist_ok=True)
        out = f"{DATA}/{t}/thumbnail.png"
        open(out, "wb").write(img)
        print(f"{t}: {len(fc['features'])} features, {len(img)} bytes, "
              f"probe {len(probe)} vs blank {len(blank)} -> {out}")


if __name__ == "__main__":
    main()
