package main

import (
	"context"
	"io/fs"
	"net/url"
	"strings"

	"github.com/apache/iceberg-go/io"
)

// mappedFS lets the Hadoop catalog write to a local directory while every
// path recorded in table metadata, manifest lists and manifests is the final
// public URL. A name such as
//
//	https://data.source.coop/acct/prod/warehouse/t/metadata/v1.metadata.json
//
// is stored at <root>/warehouse/t/metadata/v1.metadata.json, where root is
// the local directory that will be uploaded as the base URI.
type mappedFS struct {
	baseURI string // no trailing slash
	root    string // local directory
	local   io.LocalFS
}

func (m mappedFS) path(name string) string {
	if rest, ok := strings.CutPrefix(name, m.baseURI); ok {
		return m.root + rest
	}
	return name
}

func (m mappedFS) Open(ctx context.Context, n string) (io.File, error) {
	return m.local.Open(ctx, m.path(n))
}
func (m mappedFS) ReadFile(ctx context.Context, n string) ([]byte, error) {
	return m.local.ReadFile(ctx, m.path(n))
}
func (m mappedFS) Create(ctx context.Context, n string) (io.FileWriter, error) {
	return m.local.Create(ctx, m.path(n))
}
func (m mappedFS) WriteFile(ctx context.Context, n string, p []byte) error {
	return m.local.WriteFile(ctx, m.path(n), p)
}
func (m mappedFS) Remove(ctx context.Context, n string) error {
	return m.local.Remove(ctx, m.path(n))
}
func (m mappedFS) RemoveAll(ctx context.Context, n string) error {
	return m.local.RemoveAll(ctx, m.path(n))
}
func (m mappedFS) MkdirAll(ctx context.Context, n string) error {
	return m.local.MkdirAll(ctx, m.path(n))
}
func (m mappedFS) Stat(ctx context.Context, n string) (fs.FileInfo, error) {
	return m.local.Stat(ctx, m.path(n))
}
func (m mappedFS) Rename(ctx context.Context, o, n string) error {
	return m.local.Rename(ctx, m.path(o), m.path(n))
}
func (m mappedFS) RenameNoReplace(ctx context.Context, o, n string) error {
	return m.local.RenameNoReplace(ctx, m.path(o), m.path(n))
}

// WalkDir hands the callback public-URL paths so the catalog sees one
// consistent namespace.
func (m mappedFS) WalkDir(ctx context.Context, root string, fn fs.WalkDirFunc) error {
	lroot := m.path(root)
	return m.local.WalkDir(ctx, lroot, func(p string, d fs.DirEntry, err error) error {
		if rest, ok := strings.CutPrefix(p, m.root); ok {
			p = m.baseURI + rest
		}
		return fn(p, d, err)
	})
}

// registerScheme builds a registry that serves the base URI's scheme from
// the local directory.
func newRegistry(baseURI, root string) (*io.Registry, error) {
	u, err := url.Parse(baseURI)
	if err != nil {
		return nil, err
	}
	reg := io.NewRegistry()
	m := mappedFS{baseURI: baseURI, root: root}
	err = reg.Register(u.Scheme, func(context.Context, *url.URL, map[string]string) (io.IO, error) { return m, nil })
	return reg, err
}
