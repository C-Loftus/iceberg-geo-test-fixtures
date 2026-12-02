package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

// source is one input GeoParquet file, loaded as plain columns.
type source struct {
	n    int
	cols map[string]arrow.Array // by output column name
}

// loadSource reads an input GeoParquet file. If limit > 0 it takes
// a seeded random sample of that many rows (in shuffled order, so the table
// is deliberately not spatially ordered). Otherwise rows keep source order.
func loadSource(ctx context.Context, path string, limit int, seed uint64) (*source, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	pf, err := file.NewParquetReader(f)
	if err != nil {
		return nil, err
	}
	rdr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		return nil, err
	}
	tbl, err := rdr.ReadTable(ctx)
	if err != nil {
		return nil, err
	}
	defer tbl.Release()

	n := int(tbl.NumRows())
	idx := make([]int64, n)
	for i := range idx {
		idx[i] = int64(i)
	}
	if limit > 0 && limit < n {
		r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
		r.Shuffle(n, func(i, j int) { idx[i], idx[j] = idx[j], idx[i] })
		idx = idx[:limit]
		n = limit
	}
	ib := array.NewInt64Builder(memory.DefaultAllocator)
	ib.AppendValues(idx, nil)
	indices := ib.NewArray()
	defer indices.Release()

	take := func(a *arrow.Chunked) (arrow.Array, error) {
		c, err := concat(a)
		if err != nil {
			return nil, err
		}
		defer c.Release()
		res, err := compute.TakeArray(ctx, c, indices)
		return res, err
	}

	s := &source{n: n, cols: map[string]arrow.Array{}}
	// URI columns are reduced to their last path segment, so the fixtures
	// carry plain identifiers rather than links to the upstream source.
	rename := map[string]string{"@id": "id", "mainstem_uri": "mainstem_id"}
	for i, fld := range tbl.Schema().Fields() {
		name := fld.Name
		if r, ok := rename[name]; ok {
			name = r
		}
		a, err := take(tbl.Column(i).Data())
		if err != nil {
			return nil, fmt.Errorf("column %s: %w", fld.Name, err)
		}
		if name == "id" || name == "mainstem_id" {
			b, err := lastSegment(a)
			a.Release()
			if err != nil {
				return nil, fmt.Errorf("column %s: %w", fld.Name, err)
			}
			a = b
		}
		s.cols[name] = a
	}
	// Derived columns used by the schema-evolution fixture.
	bb := s.cols["bbox"].(*array.Struct)
	xmin := bb.Field(0).(*array.Float64)
	ymin := bb.Field(1).(*array.Float64)
	xmax := bb.Field(2).(*array.Float64)
	ymax := bb.Field(3).(*array.Float64)
	hb := array.NewFloat64Builder(memory.DefaultAllocator)
	wb := array.NewFloat64Builder(memory.DefaultAllocator)
	rb := array.NewInt32Builder(memory.DefaultAllocator)
	for i := 0; i < n; i++ {
		w := xmax.Value(i) - xmin.Value(i)
		wb.Append(w)
		hb.Append(ymax.Value(i) - ymin.Value(i))
		switch {
		case w < 0.25:
			rb.Append(1)
		case w < 0.5:
			rb.Append(2)
		case w < 1:
			rb.Append(3)
		case w < 2:
			rb.Append(4)
		default:
			rb.Append(5)
		}
	}
	s.cols["bbox_width"] = wb.NewArray()
	s.cols["bbox_height"] = hb.NewArray()
	s.cols["size_rank"] = rb.NewArray()
	return s, nil
}

// lastSegment maps each URI string to the text after its final '/'.
func lastSegment(a arrow.Array) (arrow.Array, error) {
	var get func(int) string
	switch v := a.(type) {
	case *array.String:
		get = v.Value
	case *array.LargeString:
		get = v.Value
	case *array.StringView:
		get = v.Value
	default:
		return nil, fmt.Errorf("want a string column, got %s", a.DataType())
	}
	b := array.NewStringBuilder(memory.DefaultAllocator)
	defer b.Release()
	for i := 0; i < a.Len(); i++ {
		if a.IsNull(i) {
			b.AppendNull()
			continue
		}
		v := get(i)
		b.Append(v[strings.LastIndex(v, "/")+1:])
	}
	return b.NewArray(), nil
}

func concat(c *arrow.Chunked) (arrow.Array, error) {
	return array.Concatenate(c.Chunks(), memory.DefaultAllocator)
}
