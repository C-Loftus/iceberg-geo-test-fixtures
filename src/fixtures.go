package main

import (
	"fmt"

	"context"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

func castTo(a arrow.Array, to arrow.DataType) (arrow.Array, error) {
	d := compute.NewDatum(a.Data())
	defer d.Release()
	out, err := compute.CastDatum(context.Background(), d, compute.SafeCastOptions(to))
	if err != nil {
		return nil, err
	}
	return out.(*compute.ArrayDatum).MakeArray(), nil
}

var _ = array.NewSlice

// splits returns n+1 boundaries dividing total rows evenly into n chunks.
func splits(total, n int) []int {
	b := make([]int, n+1)
	for i := range b {
		b[i] = total * i / n
	}
	return b
}

// tag points a new tag ref at the table's current snapshot. iceberg-go has no
// transaction helper for tags, so the set-snapshot-ref update is committed
// straight to the catalog.
func (g *gen) tag(tbl *table.Table, name string) (*table.Table, error) {
	snap := tbl.CurrentSnapshot()
	if snap == nil {
		return nil, fmt.Errorf("tag %q: table has no current snapshot", name)
	}
	ident := tbl.Identifier()
	reqs := []table.Requirement{
		table.AssertTableUUID(tbl.Metadata().TableUUID()),
		table.AssertRefSnapshotID(name, nil), // the tag must not exist yet
	}
	upd := []table.Update{table.NewSetSnapshotRefUpdate(name, snap.SnapshotID, table.TagRef, -1, -1, -1)}
	if _, _, err := g.cat.CommitTable(g.ctx, ident, reqs, upd); err != nil {
		return nil, fmt.Errorf("tag %q: %w", name, err)
	}
	return g.cat.LoadTable(g.ctx, ident)
}

// snapshots_basic: 3 append snapshots, schema never changes. The first two
// are tagged so they can be read by name.
func (g *gen) snapshotsBasic() error {
	tbl, err := g.create("snapshots_basic", baseSchema(iceberg.GeometryType{}), nil)
	if err != nil {
		return err
	}
	s := g.src["dams"]
	b := splits(s.n, 3)
	for i := 0; i < 3; i++ {
		tbl, err = appendRows(g.ctx, tbl, s, nil, b[i], b[i+1], iceberg.Properties{"fixture.batch": fmt.Sprint(i + 1)})
		if err != nil {
			return err
		}
		if i < 2 {
			if tbl, err = g.tag(tbl, fmt.Sprintf("batch-%d", i+1)); err != nil {
				return err
			}
		}
	}
	return nil
}

// snapshots_schema_evolution: every snapshot is written under a different
// schema (add column, rename, drop, widen), so reading old snapshots needs
// per-snapshot schema resolution. Each snapshot is tagged with the schema it
// was written under, so reading a tag must use that snapshot's schema-id.
func (g *gen) schemaEvolution() error {
	tbl, err := g.create("snapshots_schema_evolution", baseSchema(iceberg.GeometryType{}), nil)
	if err != nil {
		return err
	}
	s := g.src["hu08"]
	b := splits(s.n, 4)
	alias := map[string]string{"name": "feature_name", "description": "feature_description"}
	tags := []string{"schema-original", "schema-added-columns", "schema-renamed-dropped-widened", "schema-added-bbox-height"}
	step := func(i int) error {
		tbl, err = appendRows(g.ctx, tbl, s, alias, b[i], b[i+1], iceberg.Properties{"fixture.batch": fmt.Sprint(i + 1)})
		if err != nil {
			return err
		}
		tbl, err = g.tag(tbl, tags[i])
		return err
	}
	// snapshot 1: original schema.
	if err = step(0); err != nil {
		return err
	}
	// snapshot 2: add bbox_width (double) and size_rank (int).
	txn := tbl.NewTransaction()
	if err = txn.UpdateSchema(true, false).
		AddColumn([]string{"bbox_width"}, iceberg.PrimitiveTypes.Float64, "bbox width in degrees", false, nil).
		AddColumn([]string{"size_rank"}, iceberg.PrimitiveTypes.Int32, "1 (small) to 5 (large)", false, nil).
		Commit(); err != nil {
		return err
	}
	if tbl, err = txn.Commit(g.ctx); err != nil {
		return err
	}
	if err = step(1); err != nil {
		return err
	}
	// snapshot 3: rename two columns, drop mainstem_id, widen size_rank to long.
	txn = tbl.NewTransaction()
	if err = txn.UpdateSchema(true, false).
		RenameColumn([]string{"feature_name"}, "name").
		RenameColumn([]string{"feature_description"}, "description").
		DeleteColumn([]string{"mainstem_id"}).
		UpdateColumn([]string{"size_rank"}, table.ColumnUpdate{FieldType: iceberg.Optional[iceberg.Type]{Val: iceberg.PrimitiveTypes.Int64, Valid: true}}).
		Commit(); err != nil {
		return err
	}
	if tbl, err = txn.Commit(g.ctx); err != nil {
		return err
	}
	if err = step(2); err != nil {
		return err
	}
	// snapshot 4: add another column last.
	txn = tbl.NewTransaction()
	if err = txn.UpdateSchema(true, false).
		AddColumn([]string{"bbox_height"}, iceberg.PrimitiveTypes.Float64, "added last", false, nil).
		Commit(); err != nil {
		return err
	}
	if tbl, err = txn.Commit(g.ctx); err != nil {
		return err
	}
	alias["bbox_height"] = "bbox_height"
	return step(3)
}

func (g *gen) polygonTable(name string, geo iceberg.Type, srcName string) error {
	tbl, err := g.create(name, baseSchema(geo), nil)
	if err != nil {
		return err
	}
	s := g.src[srcName]
	_, err = appendRows(g.ctx, tbl, s, nil, 0, s.n, nil)
	return err
}

// explicit non-default CRS (NAD83) on a native geometry column. Coordinates are
// the source lon/lat, not reprojected: this fixture tests CRS plumbing.
func (g *gen) geometryCRS() error {
	return g.polygonTable("geometry_crs", geomType("EPSG:4269"), "counties")
}

// geometry with the CRS omitted: must be read as OGC:CRS84.
func (g *gen) geometryDefaultCRS() error {
	return g.polygonTable("geometry_default_crs", iceberg.GeometryType{}, "hu08")
}

// native geography, default CRS and spherical edges.
func (g *gen) geography() error {
	return g.polygonTable("geography", iceberg.GeographyType{}, "counties")
}

const hilbertBatches = 8

// Same 20k shuffled points, written as several files with no spatial order.
func (g *gen) hilbertUnsorted() error {
	return g.pointBatches("hilbert_unsorted")
}

func (g *gen) pointBatches(name string) error {
	tbl, err := g.create(name, baseSchema(iceberg.GeometryType{}), iceberg.Properties{
		"write.parquet.row-group-limit": "2000",
	})
	if err != nil {
		return err
	}
	s := g.src["dams"]
	b := splits(s.n, hilbertBatches)
	for i := 0; i < hilbertBatches; i++ {
		if tbl, err = appendRows(g.ctx, tbl, s, nil, b[i], b[i+1], nil); err != nil {
			return err
		}
	}
	return nil
}

// Same data, then compacted with iceberg-go's Hilbert ordering. The last
// unsorted snapshot is tagged pre-compaction for before/after comparison.
func (g *gen) hilbertSorted() error {
	if err := g.pointBatches("hilbert_sorted"); err != nil {
		return err
	}
	tbl, err := g.cat.LoadTable(g.ctx, g.ident("hilbert_sorted"))
	if err != nil {
		return err
	}
	if tbl, err = g.tag(tbl, "pre-compaction"); err != nil {
		return err
	}
	tasks, err := tbl.Scan().PlanFiles(g.ctx)
	if err != nil {
		return err
	}
	var size int64
	for _, t := range tasks {
		size += t.File.FileSizeBytes()
	}
	grp := table.CompactionTaskGroup{PartitionKey: "all", Tasks: tasks, TotalSizeBytes: size}
	res, err := tbl.RewriteDataFiles(g.ctx, []table.CompactionTaskGroup{grp}, table.RewriteDataFilesOptions{
		SnapshotProps: iceberg.Properties{"fixture.sort": "hilbert(geometry)"},
		GroupOptions: []table.CompactionGroupOption{
			table.WithCompactionGeometryHilbertOrder("geometry"),
			table.WithCompactionParquetRowGroupLimit(2000),
			table.WithCompactionTargetFileSize(96 << 10),
		},
	})
	if err != nil {
		return err
	}
	fmt.Printf("hilbert rewrite: %+v\n", *res)
	return nil
}
