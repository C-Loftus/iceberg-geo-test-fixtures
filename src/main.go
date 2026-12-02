// Command fixtures generates small Iceberg v3 geospatial test tables in a
// Hadoop catalog, using iceberg-go, from GeoParquet sources.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/hadoop"
	"github.com/apache/iceberg-go/table"
	"github.com/geoarrow/geoarrow-go"
)

const namespace = "fixtures"

type gen struct {
	ctx     context.Context
	cat     *hadoop.Catalog
	baseURI string
	src     map[string]*source
}

func main() {
	var (
		baseURI = flag.String("base-uri", "https://data.source.coop/c-loftus/iceberg-geo-test-fixtures",
			"public URI the contents of -out will be served from; recorded in all table metadata")
		out    = flag.String("out", "../data", "local output directory (the root of -base-uri)")
		srcDir = flag.String("src", "", "directory holding ref:dams.parquet, ref:hu08.parquet, ref:counties.parquet")
		only   = flag.String("only", "", "comma-separated table names to build (default all)")
	)
	flag.Parse()
	if *srcDir == "" {
		log.Fatal("-src is required")
	}
	ctx := context.Background()
	base := strings.TrimRight(*baseURI, "/")
	root, err := filepath.Abs(*out)
	check(err)

	reg, err := newRegistry(base, root)
	check(err)
	cat, err := hadoop.NewCatalog(ctx, "fixtures", base+"/warehouse",
		iceberg.Properties{"allow-unsafe-commits": "true"}, hadoop.WithIORegistry(reg))
	check(err)
	check(os.MkdirAll(filepath.Join(root, "warehouse"), 0o755))
	if err := cat.CreateNamespace(ctx, table.Identifier{namespace}, nil); err != nil {
		log.Printf("namespace: %v", err)
	}

	g := &gen{ctx: ctx, cat: cat, baseURI: base, src: map[string]*source{}}
	load := func(name string, limit int) {
		s, err := loadSource(ctx, filepath.Join(*srcDir, "ref:"+name+".parquet"), limit, 42)
		check(err)
		g.src[name] = s
		log.Printf("loaded %s: %d rows", name, s.n)
	}
	load("dams", 20000)
	load("hu08", 0)
	load("counties", 0)

	builders := []struct {
		name string
		fn   func() error
	}{
		{"snapshots_basic", g.snapshotsBasic},
		{"snapshots_schema_evolution", g.schemaEvolution},
		{"geometry_crs", g.geometryCRS},
		{"geometry_default_crs", g.geometryDefaultCRS},
		{"geography", g.geography},
		{"hilbert_unsorted", g.hilbertUnsorted},
		{"hilbert_sorted", g.hilbertSorted},
	}
	want := map[string]bool{}
	for _, n := range strings.Split(*only, ",") {
		if n != "" {
			want[n] = true
		}
	}
	for _, b := range builders {
		if len(want) > 0 && !want[b.name] {
			continue
		}
		log.Printf("== %s", b.name)
		check(g.dropIfExists(b.name))
		check(b.fn())
	}
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func (g *gen) ident(name string) table.Identifier { return table.Identifier{namespace, name} }

func (g *gen) dropIfExists(name string) error {
	ok, err := g.cat.CheckTableExists(g.ctx, g.ident(name))
	if err != nil || !ok {
		return err
	}
	return g.cat.PurgeTable(g.ctx, g.ident(name))
}

func (g *gen) create(name string, sc *iceberg.Schema, props iceberg.Properties) (*table.Table, error) {
	p := iceberg.Properties{"format-version": "3"}
	for k, v := range props {
		p[k] = v
	}
	return g.cat.CreateTable(g.ctx, g.ident(name), sc, catalog.WithProperties(p))
}

// baseSchema is the common feature schema with the given geometry-ish type.
func baseSchema(geo iceberg.Type) *iceberg.Schema {
	return iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 2, Name: "feature_name", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 3, Name: "feature_description", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 4, Name: "mainstem_id", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 5, Name: "geometry", Type: geo},
	)
}

// record builds a record of rows [lo,hi) of s for the table's *current*
// schema. aliases maps a current column name to the source column name.
func record(s *source, sc *iceberg.Schema, aliases map[string]string, lo, hi int) (arrow.RecordBatch, error) {
	asc, err := table.SchemaToArrowSchema(sc, nil, false, false)
	if err != nil {
		return nil, err
	}
	cols := make([]arrow.Array, len(asc.Fields()))
	for i, f := range asc.Fields() {
		name := f.Name
		if a, ok := aliases[name]; ok {
			name = a
		}
		a, ok := s.cols[name]
		if !ok {
			return nil, fmt.Errorf("no source column for %q", name)
		}
		sl := array.NewSlice(a, int64(lo), int64(hi))
		if et, ok := f.Type.(arrow.ExtensionType); ok {
			sl = array.NewExtensionArrayWithStorage(et, sl)
		} else if !arrow.TypeEqual(sl.DataType(), f.Type) {
			sl, err = castTo(sl, f.Type)
			if err != nil {
				return nil, err
			}
		}
		cols[i] = sl
	}
	return array.NewRecordBatch(asc, cols, int64(hi-lo)), nil
}

func appendRows(ctx context.Context, tbl *table.Table, s *source, aliases map[string]string, lo, hi int, props iceberg.Properties) (*table.Table, error) {
	rec, err := record(s, tbl.Schema(), aliases, lo, hi)
	if err != nil {
		return nil, err
	}
	defer rec.Release()
	rdr, err := array.NewRecordReader(rec.Schema(), []arrow.RecordBatch{rec})
	if err != nil {
		return nil, err
	}
	defer rdr.Release()
	return tbl.Append(ctx, rdr, props)
}

var _ = memory.DefaultAllocator
var _ = geoarrow.NewWKBType

func mustGeom(f func() (iceberg.Type, error)) iceberg.Type {
	t, err := f()
	check(err)
	return t
}

func geomType(crs string) iceberg.Type {
	return mustGeom(func() (iceberg.Type, error) { return iceberg.GeometryTypeOf(crs) })
}

func geogType(crs, algo string) iceberg.Type {
	return mustGeom(func() (iceberg.Type, error) { return iceberg.GeographyTypeOf(crs, algo) })
}
