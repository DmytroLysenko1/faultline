package routerulestest

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

const (
	fileName = "routes.yaml"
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
	return filetest.Write(tb, fileName, []byte(content))
}
