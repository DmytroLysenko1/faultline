package tokens

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/ingestauth"
	"github.com/DmytroLysenko1/faultline/internal/application/tokenadmin"
	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	wallclock "github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tenanttest"
)

const (
	quickReload      = time.Second
	quickRetry       = 100 * time.Millisecond
	quickCheck       = 400 * time.Millisecond
	quickReread      = 500 * time.Millisecond
	onlyNode         = 0
	registeredTokens = 3
	lateSeed         = registeredTokens + 1
)

var errStoreChanged = errors.New("the store changed while it was copied")

type storedFile struct {
	Size       int64
	ModifiedAt int64
}

type epochVerdict struct {
	Regressed       bool
	RegressedChecks uint64
	EpochChanges    uint64
}

func TestAServerRestartAfterRevokesIsNoRegression(t *testing.T) {
	tests := []struct {
		name       string
		nodes      int
		kept       int
		restart    func(t *testing.T, b *bed)
		wantBefore bucketState
	}{
		{
			name:       "the last two of three revoked, one node restarted",
			nodes:      singleNode,
			kept:       1,
			restart:    restartOnlyNode,
			wantBefore: lastTwoRevoked(),
		},
		{
			name:       "all three revoked, one node restarted",
			nodes:      singleNode,
			restart:    restartOnlyNode,
			wantBefore: allRevoked(),
		},
		{
			name:       "the last two of three revoked, the leader of three nodes restarted",
			nodes:      threeNodes,
			kept:       1,
			restart:    restartBucketLeader,
			wantBefore: lastTwoRevoked(),
		},
		{
			name:       "all three revoked, the leader of three nodes restarted",
			nodes:      threeNodes,
			restart:    restartBucketLeader,
			wantBefore: allRevoked(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := startBed(t, tt.nodes, syncEveryWrite)
			mustCreate(t, b.conn, tt.nodes)
			store := b.store(t)
			issued := registerTokens(t, store)
			watching := keepChecking(t, openQuickDirectory(t, b.conn))
			revokeTokens(t, store, issued[tt.kept:])
			before := awaitState(t, store.reader)
			tt.wantBefore.Created = before.Created
			difftest.Assert(t, "state before the restart", tt.wantBefore, before)
			awaitVerdictSince(t, watching, time.Now())

			tt.restart(t, b)
			after := awaitState(t, store.reader)

			logStates(t, before, after)
			difftest.Assert(t, "the restart read as a rollback", false, rolledBack(after, before))
			awaitVerdictSince(t, watching, time.Now())
			assertNoRegression(t, "the running directory", watching.directory)

			late := registerToken(t, store, lateSeed)
			live := append(slices.Clone(issued[:tt.kept]), late)
			offered := append(slices.Clone(issued), late)
			restarted := openQuickDirectory(t, dial(t, b.cluster.URLs()))
			assertNoRegression(t, "a restarted directory", restarted)
			difftest.Assert(t, "tokens a restarted directory accepts", tokenIDs(live), accepted(t, restarted, offered))
			watching.waitUntil(t, natsjstest.SettleWithin, func() bool {
				return watching.has(late.ID)
			})
			difftest.Assert(t, "tokens the running directory accepts", tokenIDs(live), accepted(t, watching.directory, offered))
		})
	}
}

func TestAHardStopAfterRevokesIsNoRegressionAndBringsNoTokenBack(t *testing.T) {
	tests := []struct {
		name       string
		kept       int
		wantBefore bucketState
	}{
		{
			name:       "the last two of three revoked",
			kept:       1,
			wantBefore: lastTwoRevoked(),
		},
		{
			name:       "all three revoked",
			wantBefore: allRevoked(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			liveStore := t.TempDir()
			live := startBed(t, singleNode, syncEveryWrite, storedAt(liveStore))
			mustCreate(t, live.conn, singleNode)
			store := live.store(t)
			issued := registerTokens(t, store)
			kept, revoked := issued[:tt.kept], issued[tt.kept:]
			revokeTokens(t, store, revoked)
			before := awaitState(t, store.reader)
			tt.wantBefore.Created = before.Created
			difftest.Assert(t, "state before the hard stop", tt.wantBefore, before)
			var reading atomic.Pointer[bucketReader]
			reading.Store(&store.reader)
			watching := keepChecking(t, directoryOver(t, &reading))

			crashed := startBed(t, singleNode, syncEveryWrite, storedAt(crashImage(t, liveStore)))
			recovered := crashed.store(t).reader
			after := awaitState(t, recovered)
			reading.Store(&recovered)

			logStates(t, before, after)
			difftest.Assert(t, "the hard stop read as a rollback", false, rolledBack(after, before))
			awaitVerdictSince(t, watching, time.Now())
			assertNoRegression(t, "the running directory", watching.directory)
			opened := openQuickDirectory(t, crashed.conn)
			assertNoRegression(t, "a freshly opened directory", opened)
			difftest.Assert(t, "kept tokens accepted after the hard stop", tokenIDs(kept), accepted(t, opened, kept))
			difftest.Assert(t, "revoked tokens accepted after the hard stop", []credential.ID{}, accepted(t, opened, revoked))
		})
	}
}

func lastTwoRevoked() bucketState {
	return bucketState{
		FirstSeq: 1,
		LastSeq:  3,
		Msgs:     1,
	}
}

func allRevoked() bucketState {
	return bucketState{
		FirstSeq: 4,
		LastSeq:  3,
	}
}

func logStates(t *testing.T, before, after bucketState) {
	t.Helper()
	t.Logf("before: FirstSeq %d, LastSeq %d, Msgs %d", before.FirstSeq, before.LastSeq, before.Msgs)
	t.Logf("after: FirstSeq %d, LastSeq %d, Msgs %d", after.FirstSeq, after.LastSeq, after.Msgs)
}

func storedAt(store string) func(*server.Options) {
	return func(options *server.Options) {
		options.StoreDir = store
	}
}

func crashImage(t *testing.T, liveStore string) string {
	t.Helper()
	var image string
	natsjstest.Eventually(t, "a copy of a store that nobody writes meanwhile", func(context.Context) error {
		image = t.TempDir()
		return copyUnchanged(liveStore, image)
	})
	return image
}

func copyUnchanged(from, to string) error {
	before, err := storedFiles(from)
	if err != nil {
		return err
	}
	if err := os.CopyFS(to, os.DirFS(from)); err != nil {
		return fmt.Errorf("copy the store: %w", err)
	}
	after, err := storedFiles(from)
	if err != nil {
		return err
	}
	if !maps.Equal(before, after) {
		return errStoreChanged
	}
	return nil
}

func storedFiles(root string) (map[string]storedFile, error) {
	files := map[string]storedFile{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return fmt.Errorf("stat %s: %w", path, err)
		}
		files[path] = storedFile{
			Size:       info.Size(),
			ModifiedAt: info.ModTime().UnixNano(),
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("list the store: %w", err)
	}
	return files, nil
}

func directoryOver(t *testing.T, reading *atomic.Pointer[bucketReader]) *Directory {
	t.Helper()
	directory, err := newDirectory(
		func(ctx context.Context) (bucketState, configVerdict, error) {
			return reading.Load().readState(ctx)
		},
		func(ctx context.Context) (bucketEntries, configVerdict, error) {
			return reading.Load().readEntries(ctx)
		},
		quickDirectoryOptions(),
	)
	if err != nil {
		t.Fatalf("newDirectory: %v", err)
	}
	if err := directory.load(t.Context()); err != nil {
		t.Fatalf("load: %v", err)
	}
	return directory
}

func syncEveryWrite(options *server.Options) {
	options.SyncAlways = true
}

func restartOnlyNode(t *testing.T, b *bed) {
	t.Helper()
	b.cluster.Stop(onlyNode)
	b.cluster.Restart(onlyNode)
	b.cluster.AwaitLeader()
}

func restartBucketLeader(t *testing.T, b *bed) {
	t.Helper()
	leader := awaitLeader(t, "a bucket leader to restart", b.cluster.Servers, leadsBucket)
	others := slices.Delete(slices.Clone(b.cluster.Servers), leader, leader+1)
	b.cluster.Stop(leader)
	awaitLeader(t, "another bucket leader", others, leadsBucket)
	b.cluster.Restart(leader)
	b.cluster.AwaitLeader()
}

func registerTokens(t *testing.T, store *Store) []credential.IngestToken {
	t.Helper()
	return lo.Times(registeredTokens, func(index int) credential.IngestToken {
		return registerToken(t, store, byte(index+1))
	})
}

func registerToken(t *testing.T, store *Store, seed byte) credential.IngestToken {
	t.Helper()
	generated := testToken(t, seed)
	if err := store.Register(settleContext(t, settleTime), &generated.Grant); err != nil {
		t.Fatalf("Register %s: %v", generated.Grant.ID, err)
	}
	return generated.Token
}

func revokeTokens(t *testing.T, store *Store, tokens []credential.IngestToken) {
	t.Helper()
	for _, token := range tokens {
		revocation, err := store.Revoke(settleContext(t, settleTime), token.ID)
		if err != nil || revocation != tokenadmin.Revoked {
			t.Fatalf("Revoke %s = %v, %v; want it revoked", token.ID, revocation, err)
		}
	}
}

func awaitState(t *testing.T, reader bucketReader) bucketState {
	t.Helper()
	var state bucketState
	natsjstest.Eventually(t, "a bucket state from a leader with a quorum", func(ctx context.Context) error {
		var err error
		state, _, err = reader.readState(ctx)
		return err
	})
	return state
}

func quickDirectoryOptions() *DirectoryOptions {
	return &DirectoryOptions{
		Clock:          wallclock.System{},
		ReloadInterval: quickReload,
		RetryEvery:     quickRetry,
		CheckTime:      quickCheck,
		RereadTime:     quickReread,
		APIPrefix:      natsjs.LocalAPIPrefix,
	}
}

func openQuickDirectory(t *testing.T, conn *natsjs.Conn) *Directory {
	t.Helper()
	var directory *Directory
	natsjstest.Eventually(t, "a token directory that opens", func(ctx context.Context) error {
		var err error
		directory, err = OpenDirectory(ctx, conn, quickDirectoryOptions())
		return err
	})
	return directory
}

func awaitVerdictSince(t *testing.T, watching *running, since time.Time) {
	t.Helper()
	watching.waitUntil(t, natsjstest.SettleWithin, func() bool {
		return watching.directory.Stats().Regressed ||
			watching.directory.Snapshot(t.Context()).CheckedAt.After(since)
	})
}

func assertNoRegression(t *testing.T, who string, directory *Directory) {
	t.Helper()
	stats := directory.Stats()
	difftest.Assert(t, who+" on the bucket epoch", epochVerdict{}, epochVerdict{
		Regressed:       stats.Regressed,
		RegressedChecks: stats.RegressedChecks,
		EpochChanges:    stats.EpochChanges,
	})
}

func accepted(t *testing.T, directory *Directory, offered []credential.IngestToken) []credential.ID {
	t.Helper()
	authenticator, err := ingestauth.NewAuthenticator(directory, wallclock.System{}, ingestauth.Policy{
		Tenant:       tenanttest.Tenant,
		MaxStaleness: staleAfter,
		CheckHorizon: quickDirectoryOptions().Horizon(),
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	var admitted []credential.ID
	for _, token := range offered {
		principal, err := authenticator.Authenticate(t.Context(), credential.Reveal(token))
		if errors.Is(err, ingestauth.ErrUnauthenticated) {
			continue
		}
		if err != nil {
			t.Fatalf("Authenticate %s: %v", token.ID, err)
		}
		admitted = append(admitted, principal.TokenID)
	}
	return admitted
}

func tokenIDs(tokens []credential.IngestToken) []credential.ID {
	return lo.Map(tokens, func(token credential.IngestToken, _ int) credential.ID {
		return token.ID
	})
}
