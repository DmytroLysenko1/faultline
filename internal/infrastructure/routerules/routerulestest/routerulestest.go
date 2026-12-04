package routerulestest

import (
	"os"
	"path/filepath"
	"testing"
)

const (
	FileMode = 0o600
	Catalog  = `version: 1
services:
  - namespace: shop
    name: catalog
    routes:
      - /products/{sku}/reviews
`
	Clashing = `version: 1
services:
  - namespace: shop
    name: catalog
    routes:
      - /products/{sku}/reviews
      - /products/{id}/reviews
`
)

func Write(tb testing.TB, content string) string {
	tb.Helper()
	path := filepath.Join(tb.TempDir(), "routes.yaml")
	if err := os.WriteFile(path, []byte(content), FileMode); err != nil {
		tb.Fatalf("write rules: %v", err)
	}
	return path
}
