package tokensruntest

import (
	"testing"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

func BucketGrants(t *testing.T, url string) []credential.Grant {
	t.Helper()
	conn := natsunittest.Dial(t, rightstest.ConnOptions(t, rights.TokensName, url))
	store, err := tokens.OpenStore(t.Context(), conn, clock.System{})
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	listing, err := store.List(t.Context())
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	return listing.Grants
}

func GrantIDs(grants []credential.Grant) []credential.ID {
	return lo.Map(grants, func(grant credential.Grant, _ int) credential.ID {
		return grant.ID
	})
}
