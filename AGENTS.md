The follow project stores test geospatial test fixtures for Iceberg. It uses the Hadoop catalog so that the table can be statically queried from an object storage bucket.

This project uses iceberg-go to generate the test fixtures. All code should go in `src/` and all data outputs should go in `data/`. All data will be uploaded to source.coop via the CLI by hand. There should be test fixtures for

- Snapshots without schema evolution
- Snapshots with schema evolution
- The native `GEOMETRY` type
- The native `GEOGRAPHY` type
- Omitting the CRS and ensuring any clients read it interpret that as a default of OGC:CRS84
- A table that is sorted according to the iceberg-go hilbert sort functionality

It catalogs the data in a portolan catalog using the [stac-iceberg-extension](https://github.com/portolan-sdi/stac-iceberg-extension)

The test fixtures should not be large. Each table should be around 20k features or less. The goal is that it is big enough to test some scale in a browser based application but not to overload with excessive amounts of data. 