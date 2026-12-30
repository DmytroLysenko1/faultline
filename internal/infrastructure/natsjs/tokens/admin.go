package tokens

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/tokenadmin"
	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

const (
	setupBudget  = 3 * time.Second
	compensation = 6 * time.Second

	nameSeparator = ", "
	noteSeparator = "; "
)

type AdminDeps struct {
	Output tokenadmin.Output
	Random io.Reader
	Clock  clock
}

type BucketReport struct {
	Grants  int
	Kept    []string
	Invalid []string
}

func (r BucketReport) String() string {
	notes := []string{fmt.Sprintf("token bucket ready, grants: %d", r.Grants)}
	if len(r.Kept) > 0 {
		notes = append(notes, "kept as found: "+strings.Join(r.Kept, nameSeparator))
	}
	if len(r.Invalid) > 0 {
		notes = append(notes, InvalidEntriesNote(r.Invalid))
	}
	return strings.Join(notes, noteSeparator)
}

func InitBucket(ctx context.Context, conn *natsjs.Conn, replicas int, storeClock clock) (BucketReport, error) {
	ctx, cancel := context.WithTimeout(ctx, settleTime)
	defer cancel()
	if err := reconcileBucket(ctx, conn, replicas); err != nil {
		return BucketReport{}, fmt.Errorf("reconcile the token bucket: %w", err)
	}
	store, err := OpenStore(ctx, conn, storeClock)
	if err != nil {
		return BucketReport{}, fmt.Errorf("open the token bucket: %w", err)
	}
	listing, err := store.List(ctx)
	if err != nil {
		return BucketReport{}, fmt.Errorf("list ingest tokens: %w", err)
	}
	return BucketReport{
		Grants:  len(listing.Grants),
		Kept:    store.ConfigNotes(),
		Invalid: listing.Invalid,
	}, nil
}

func OpenIssuer(ctx context.Context, conn *natsjs.Conn, replicas int, deps AdminDeps) (*tokenadmin.Admin, error) {
	setupCtx, cancel := context.WithTimeout(ctx, setupBudget)
	defer cancel()
	if err := CreateBucket(setupCtx, conn, replicas); err != nil {
		return nil, fmt.Errorf("create the token bucket: %w", err)
	}
	return OpenAdmin(setupCtx, conn, deps)
}

func OpenAdmin(ctx context.Context, conn *natsjs.Conn, deps AdminDeps) (*tokenadmin.Admin, error) {
	openCtx, cancel := context.WithTimeout(ctx, setupBudget)
	defer cancel()
	store, err := OpenStore(openCtx, conn, deps.Clock)
	if err != nil {
		return nil, fmt.Errorf("open the token bucket: %w", err)
	}
	return tokenadmin.NewAdmin(store, deps.Random, deps.Clock, deps.Output, adminBudget())
}

func adminBudget() tokenadmin.Budget {
	return tokenadmin.Budget{
		Settle:       settleTime,
		Compensation: compensation,
	}
}

func IssuedNote(id credential.ID, tenant string) string {
	return fmt.Sprintf("ingest token %s for tenant %s is stored; %s", id, tenant, acceptedWithin())
}

func RevocationNote(id credential.ID, revocation tokenadmin.Revocation) string {
	if revocation == tokenadmin.Absent {
		return fmt.Sprintf("ingest token %s is absent: revoked just now or never existed; %s", id, hintCheckList)
	}
	return fmt.Sprintf("ingest token %s revoked; %s", id, revokedWithin())
}

func InvalidEntriesNote(invalid []string) string {
	if len(invalid) == 0 {
		return ""
	}
	named := namedEntries(invalid)
	names := strings.Join(named, nameSeparator)
	if unnamed := len(invalid) - len(named); unnamed > 0 {
		names += fmt.Sprintf(" and %d more", unnamed)
	}
	return fmt.Sprintf("invalid token entries: %d (%s)", len(invalid), names)
}
