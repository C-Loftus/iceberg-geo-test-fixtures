# Generating the fixtures

Needs Go 1.26+, `uv`, and Node.js 24.12+ (for the thumbnails). From the repo root:

    make generate

That runs, in order:

1. `make sources`: downloads the three input GeoParquet files
   (`ref:dams.parquet`, `ref:hu08.parquet`, `ref:counties.parquet`) into
   `.cache/src` once. Set `SRC` to use another directory.
2. Deletes `data/`.
3. `make tables`: `go run .` writes the Iceberg tables to
   `data/warehouse/fixtures/*`. URI columns are reduced to plain ids (`id`,
   `mainstem_id`).
4. `make thumbnails`: `thumbnails.sh` renders `data/<table>/thumbnail.png` with
   chiitiler, installing it into `.cache/chiitiler-<os>-<cpu>` and starting it for the run
   if no server is already on `CHIITILER_URL`.
5. `make catalog`: `build_catalog.py` writes the STAC catalog and refreshes the
   data links in the top-level README.

`-base-uri` (default `https://data.source.coop/c-loftus/iceberg-geo-test-fixtures`) is
recorded in every metadata/manifest path, via a mapped FileIO (`fs.go`), so the
contents of `data/` can be uploaded to that prefix unchanged. To publish
somewhere else, set `PUBLIC_URI` for `make generate`.
Output is deterministic apart from snapshot/UUID ids.
