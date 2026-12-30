package tokens

import (
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

func TestListNamesTheInvalidEntriesAndNeverATokenUsedAsAKey(t *testing.T) {
	const invalidID = "zzzzzzzzzzzz"
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	store := b.store(t)
	good := testGrant(t, 40)
	if err := store.Register(settleContext(t, settleTime), &good); err != nil {
		t.Fatalf("Register: %v", err)
	}
	misfiled := credential.Prefix + "bbbbbbbbbbbb_" + strings.Repeat("s", credential.SecretLength)
	for _, key := range []string{invalidID, misfiled} {
		if _, err := b.js.Publish(t.Context(), subjectPrefix+key, []byte(`{}`)); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}

	listing, err := store.List(t.Context())
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	difftest.Assert(t, "grants and invalid entries", []any{
		[]credential.ID{good.ID},
		[]string{"a key of 60 bytes that is no token id", invalidID},
	}, []any{
		ids(listing.Grants),
		listing.Invalid,
	})
}
