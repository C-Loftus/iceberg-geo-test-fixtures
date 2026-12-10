# Iceberg Geospatial Test Fixtures

Small, static [Apache Iceberg](https://iceberg.apache.org/) v3 tables for testing
geospatial Iceberg clients, including ones that run in the browser. Each table
has 20,000 rows or fewer.

The tables are written with [iceberg-go](https://github.com/apache/iceberg-go)
into a Hadoop catalog. Every path in the metadata is an absolute public URL, so a
client can read a table straight from object storage with no REST catalog service.
They are described by a Portolan STAC catalog that uses the
[STAC Iceberg extension](https://github.com/portolan-sdi/stac-iceberg-extension).

- **Data:** <https://source.coop/c-loftus/iceberg-geo-test-fixtures>
- **Code:** <https://github.com/C-Loftus/iceberg-v3-test-fixtures>
- **Catalog Viewer**: https://browser.portolan-sdi.org/#/external/https://data.source.coop/c-loftus/iceberg-geo-test-fixtures/catalog.json



## Tables

| Table | What it tests | Links |
| --- | --- | --- |
| `snapshots_basic` | Three append snapshots with no schema evolution; first two tagged `batch-1`, `batch-2` | [Iceberg](https://data.source.coop/c-loftus/iceberg-geo-test-fixtures/warehouse/fixtures/snapshots_basic/metadata/v6.metadata.json) · [STAC](https://data.source.coop/c-loftus/iceberg-geo-test-fixtures/snapshots_basic/collection.json) |
| `snapshots_schema_evolution` | Four snapshots, each under a different schema (add, rename, drop, widen `int` to `long`), each tagged by schema (`schema-original`, …) | [Iceberg](https://data.source.coop/c-loftus/iceberg-geo-test-fixtures/warehouse/fixtures/snapshots_schema_evolution/metadata/v12.metadata.json) · [STAC](https://data.source.coop/c-loftus/iceberg-geo-test-fixtures/snapshots_schema_evolution/collection.json) |
| `geometry_crs` | Native `geometry` column with an explicit CRS (`EPSG:4269`) | [Iceberg](https://data.source.coop/c-loftus/iceberg-geo-test-fixtures/warehouse/fixtures/geometry_crs/metadata/v2.metadata.json) · [STAC](https://data.source.coop/c-loftus/iceberg-geo-test-fixtures/geometry_crs/collection.json) |
| `geometry_default_crs` | Native `geometry` column with the CRS omitted; clients must read it as `OGC:CRS84` | [Iceberg](https://data.source.coop/c-loftus/iceberg-geo-test-fixtures/warehouse/fixtures/geometry_default_crs/metadata/v2.metadata.json) · [STAC](https://data.source.coop/c-loftus/iceberg-geo-test-fixtures/geometry_default_crs/collection.json) |
| `geography` | Native `geography` column (default CRS, spherical edges) | [Iceberg](https://data.source.coop/c-loftus/iceberg-geo-test-fixtures/warehouse/fixtures/geography/metadata/v2.metadata.json) · [STAC](https://data.source.coop/c-loftus/iceberg-geo-test-fixtures/geography/collection.json) |
| `hilbert_sorted` | `geometry` data sorted with iceberg-go's Hilbert ordering; unsorted snapshot tagged `pre-compaction` | [Iceberg](https://data.source.coop/c-loftus/iceberg-geo-test-fixtures/warehouse/fixtures/hilbert_sorted/metadata/v11.metadata.json) · [STAC](https://data.source.coop/c-loftus/iceberg-geo-test-fixtures/hilbert_sorted/collection.json) |
| `hilbert_unsorted` | Control for hilbert performance comparison: shuffled points in 8 files, no spatial order | [Iceberg](https://data.source.coop/c-loftus/iceberg-geo-test-fixtures/warehouse/fixtures/hilbert_unsorted/metadata/v9.metadata.json) · [STAC](https://data.source.coop/c-loftus/iceberg-geo-test-fixtures/hilbert_unsorted/collection.json) |

**Iceberg** is the table's current metadata file: pass it to any Iceberg client that
can load a table from a metadata file. **STAC** is the table's collection in the
[catalog](https://data.source.coop/c-loftus/iceberg-geo-test-fixtures/catalog.json).
For example, counting the rows of `snapshots_basic` in DuckDB:

```sql
INSTALL iceberg; LOAD iceberg;
SELECT * FROM iceberg_scan('https://data.source.coop/c-loftus/iceberg-geo-test-fixtures/warehouse/fixtures/snapshots_basic/metadata/v6.metadata.json') LIMIT 5;
```

## Regenerating

Needs Go 1.26+, [uv](https://docs.astral.sh/uv/) and Node.js 24.12+ (for the
thumbnails). See
[`src/README.md`](https://github.com/C-Loftus/iceberg-v3-test-fixtures/blob/main/src/README.md)
for details.

```sh
make generate   # deletes data/, then rebuilds tables, thumbnails and STAC catalog
make upload     # mirrors data/ and this README to source.coop, deleting anything else
```
