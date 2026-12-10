"""Write a static STAC catalog (stac-iceberg-extension) over the generated tables.

Everything is read back from the Iceberg metadata and the Parquet files in
data/, so the catalog reports what is actually on disk. Run after the Go
generator:

    uv run --with pyarrow --with fastavro python -I src/build_catalog.py

Layout written under data/:
    catalog.json
    <table>/collection.json     one STAC Collection per Iceberg table
"""

import glob
import hashlib
import json
import os
import re
import sys

import fastavro
import pyarrow.parquet as pq

BASE = os.environ.get(
    "BASE_URI", "https://data.source.coop/c-loftus/iceberg-geo-test-fixtures"
).rstrip("/")
DATA = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "data"))
WH = os.path.join(DATA, "warehouse", "fixtures")
ICEBERG_EXT = "https://schemas.portolan-sdi.org/incubating/iceberg/v1.1.0/schema.json"
TABLE_EXT = "https://stac-extensions.github.io/table/v1.2.0/schema.json"
PROJ_EXT = "https://stac-extensions.github.io/projection/v2.0.0/schema.json"
FILE_EXT = "https://stac-extensions.github.io/file/v2.1.0/schema.json"

# What each fixture is for. The first sentence is shown in catalog listings.
TABLES = {
    "snapshots_basic": (
        "Three append snapshots, no schema evolution",
        "20,000 dam points (seeded random sample) appended in three "
        "commits. The schema never changes, so every snapshot reads identically. "
        "The first two snapshots are tagged batch-1 and batch-2.",
    ),
    "snapshots_schema_evolution": (
        "Four snapshots, each written under a different schema",
        "HUC8 polygons appended in four commits with schema changes "
        "between them: add columns (bbox_width, size_rank), rename two columns, drop "
        "mainstem_id, widen size_rank int to long, add bbox_height. Reading an old snapshot "
        "requires resolving that snapshot's own schema-id. Each snapshot is tagged with "
        "the schema it was written under: schema-original, schema-added-columns, "
        "schema-renamed-dropped-widened, schema-added-bbox-height.",
    ),
    "geometry_crs": (
        "Native geometry column with an explicit non-default CRS (EPSG:4269)",
        "US county polygons in a geometry(EPSG:4269) column. The "
        "coordinates are the source lon/lat and are not reprojected; this fixture exercises "
        "CRS plumbing, not geodesy.",
    ),
    "geometry_default_crs": (
        "Native geometry column with the CRS omitted (must read as OGC:CRS84)",
        "HUC8 polygons in a plain `geometry` column. Neither the Iceberg schema nor the "
        "Parquet GEOMETRY logical type carries a CRS, so clients must interpret it as the "
        "default OGC:CRS84.",
    ),
    "geography": (
        "Native geography column (default CRS, spherical edges)",
        "US county polygons in a plain `geography` column: CRS omitted (OGC:CRS84) and the "
        "default spherical edge-interpolation algorithm.",
    ),
    "hilbert_unsorted": (
        "Control: 20,000 shuffled points in 8 files, no spatial order",
        "Same rows as hilbert_sorted before compaction, written as 8 appends of 2,500 rows "
        "with a 2,000-row Parquet row-group limit. Use it to compare pruning against "
        "hilbert_sorted.",
    ),
    "hilbert_sorted": (
        "Points compacted with iceberg-go's Hilbert ordering",
        "Same rows as hilbert_unsorted, then rewritten by iceberg-go "
        "WithCompactionGeometryHilbertOrder('geometry') in a final `replace` snapshot. Rows "
        "are ordered by the Hilbert index of each geometry's bbox center, so Parquet "
        "row-group bounding boxes are much tighter (mean ~600 vs ~2,950 square degrees). "
        "Hilbert order is not an Iceberg sort order, so no sort_order_id is recorded. "
        "Earlier snapshots still reference the unsorted files for time travel; the last "
        "unsorted snapshot is tagged pre-compaction.",
    ),
}


def latest_metadata(t):
    v = int(open(f"{WH}/{t}/metadata/version-hint.text").read())
    path = f"{WH}/{t}/metadata/v{v}.metadata.json"
    return v, json.load(open(path))


def local(url):
    return os.path.join(DATA, url[len(BASE) + 1 :])


def current_data_files(meta):
    snap = next(
        s for s in meta["snapshots"] if s["snapshot-id"] == meta["current-snapshot-id"]
    )
    out = []
    for ml in fastavro.reader(open(local(snap["manifest-list"]), "rb")):
        for e in fastavro.reader(open(local(ml["manifest_path"]), "rb")):
            if e["status"] != 2:  # not DELETED
                out.append(local(e["data_file"]["file_path"]))
    return out


def geometry_bbox(files):
    xmin = ymin = float("inf")
    xmax = ymax = float("-inf")
    for f in files:
        pf = pq.ParquetFile(f)
        ci = pf.schema.names.index("geometry")
        for i in range(pf.metadata.num_row_groups):
            s = pf.metadata.row_group(i).column(ci).geo_statistics
            if s is None:  # e.g. geography columns carry no bbox statistics
                return None
            xmin, ymin = min(xmin, s.xmin), min(ymin, s.ymin)
            xmax, ymax = max(xmax, s.xmax), max(ymax, s.ymax)
    return [xmin, ymin, xmax, ymax]


def logical(t):
    # table:columns reports the logical type without parameters.
    return t.split("(")[0] if t.startswith(("geometry", "geography")) else t


def collection(t):
    title, desc = TABLES[t]
    v, meta = latest_metadata(t)
    schema = next(s for s in meta["schemas"] if s["schema-id"] == meta["current-schema-id"])
    geo = next(f for f in schema["fields"] if f["name"] == "geometry")
    snap = next(s for s in meta["snapshots"] if s["snapshot-id"] == meta["current-snapshot-id"])
    files = current_data_files(meta)
    rows = int(snap["summary"]["total-records"])
    gtype = geo["type"]
    crs = "OGC:CRS84"
    if "(" in gtype:
        crs = gtype[gtype.index("(") + 1 : -1].split(",")[0].strip()
    meta_url = f"{BASE}/warehouse/fixtures/{t}/metadata/v{v}.metadata.json"
    bbox = geometry_bbox(files)
    if bbox is None:
        # geography has no file-level bbox stats; it holds the same county
        # rows as geometry_crs, so reuse that table's extent.
        bbox = geometry_bbox(current_data_files(latest_metadata("geometry_crs")[1]))

    c = {
        "type": "Collection",
        "stac_version": "1.1.0",
        "stac_extensions": [ICEBERG_EXT, TABLE_EXT, PROJ_EXT],
        "id": t,
        "title": title,
        "description": f"{desc}\n\nIceberg v3 test fixture generated with iceberg-go.",
        "license": "other",
        "extent": {
            "spatial": {"bbox": [bbox]},
            "temporal": {"interval": [[None, None]]},
        },
        "providers": [
            {
                "name": "Colton Loftus",
                "roles": ["host"],
                "url": "https://source.coop/c-loftus/iceberg-geo-test-fixtures",
            },
        ],
        "proj:code": crs if crs.upper().startswith("EPSG:") else "OGC:CRS84",
        "iceberg:catalog_type": "static",
        "iceberg:authorization_type": "none",
        "iceberg:table_id": f"fixtures.{t}",
        "iceberg:metadata_location": meta_url,
        "iceberg:format_version": meta["format-version"],
        "iceberg:current_snapshot_id": str(meta["current-snapshot-id"]),
        "table:primary_geometry": "geometry",
        "table:row_count": rows,
        "table:columns": [
            {"name": f["name"], "type": logical(f["type"] if isinstance(f["type"], str) else str(f["type"]))}
            for f in schema["fields"]
        ],
        "assets": {
            "iceberg": {
                "href": meta_url,
                "type": "application/vnd.apache.iceberg+json",
                "title": "Iceberg v3 table metadata",
                "roles": ["data", "metadata"],
            }
        },
        "links": [
            {"rel": "root", "href": "../catalog.json", "type": "application/json"},
            {"rel": "parent", "href": "../catalog.json", "type": "application/json"},
            {"rel": "self", "href": f"{BASE}/{t}/collection.json", "type": "application/json"},
        ],
    }
    thumb = f"{DATA}/{t}/thumbnail.png"
    if os.path.exists(thumb):  # written by build_thumbnails.py
        body = open(thumb, "rb").read()
        c["stac_extensions"].append(FILE_EXT)
        c["assets"]["thumbnail"] = {
            "href": "./thumbnail.png",
            "type": "image/png",
            "title": "Thumbnail",
            "roles": ["thumbnail"],
            "file:size": len(body),
            "file:checksum": "1220" + hashlib.sha256(body).hexdigest(),  # sha2-256 multihash
        }
    if "proj:code" in c and crs == "OGC:CRS84":
        c["proj:code"] = "OGC:CRS84"
    return c


def main():
    cols = {}
    for t in TABLES:
        c = collection(t)
        os.makedirs(f"{DATA}/{t}", exist_ok=True)
        json.dump(c, open(f"{DATA}/{t}/collection.json", "w"), indent=2)
        cols[t] = c
        print(f"{t}: {c['table:row_count']} rows, snapshot {c['iceberg:current_snapshot_id']}")

    cat = {
        "type": "Catalog",
        "stac_version": "1.1.0",
        "id": "iceberg-geo-test-fixtures",
        "title": "Iceberg v3 geospatial test fixtures",
        "description": "Small (<= 20k features) static Apache Iceberg v3 tables in a Hadoop "
        "catalog, generated with iceberg-go, for testing geospatial Iceberg clients. Covers "
        "snapshots with and without schema evolution, native GEOMETRY and GEOGRAPHY types, an "
        "omitted CRS (must read as OGC:CRS84), and Hilbert-sorted data. Described with the "
        "STAC Iceberg extension.",
        "links": [
            {"rel": "root", "href": "./catalog.json", "type": "application/json"},
            {"rel": "self", "href": f"{BASE}/catalog.json", "type": "application/json"},
        ]
        + [
            {"rel": "child", "href": f"./{t}/collection.json", "type": "application/json", "title": c["title"]}
            for t, c in cols.items()
        ],
    }
    json.dump(cat, open(f"{DATA}/catalog.json", "w"), indent=2)
    update_readme(cols)


def update_readme(cols):
    """Rewrite the last (Links) cell of each table's row in the README's Tables
    table. Metadata file names change on every regeneration, so they are never
    hand-written. The other cells are left alone."""
    path = os.path.join(DATA, "..", "README.md")
    text = open(path).read()
    for t, c in cols.items():
        links = (f"[Iceberg]({c['iceberg:metadata_location']}) · "
                 f"[STAC]({BASE}/{t}/collection.json)")
        text = re.sub(rf"^(\| `{t}` \|.*\| ).*(\|)$", rf"\g<1>{links} \g<2>", text, flags=re.M)
    # The DuckDB example reads snapshots_basic.
    meta = cols["snapshots_basic"]["iceberg:metadata_location"]
    text = re.sub(r"iceberg_scan\('[^']*'\)", f"iceberg_scan('{meta}')", text)
    open(path, "w").write(text)

if __name__ == "__main__":
    sys.exit(main())
