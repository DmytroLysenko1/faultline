package tokensrun

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/tokenadmin"
	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsexit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
)

const (
	stage         = "tokens"
	failurePrefix = "faultline tokens: "
	hintBreak     = "\n"
)

type clock interface {
	Now() time.Time
}

type connCloser interface {
	Close(ctx context.Context) error
}

type Admin struct {
	NATS           natsjs.ConnSettings
	Random         io.Reader
	Clock          clock
	Notes          io.Writer
	InboxPrefixEnv string
}

func (a *Admin) Init(ctx context.Context, replicas int) (string, error) {
	report := ""
	err := a.withConn(ctx, func(conn *natsjs.Conn) error {
		bucket, err := tokens.InitBucket(ctx, conn, replicas, a.Clock)
		if err != nil {
			return err
		}
		report = bucket.String()
		return nil
	})
	return report, err
}

func (a *Admin) Issue(ctx context.Context, out tokenadmin.Output, replicas int, tenant string) (string, error) {
	note := ""
	err := a.withConn(ctx, func(conn *natsjs.Conn) error {
		admin, err := tokens.OpenIssuer(ctx, conn, replicas, a.deps(out))
		if err != nil {
			return err
		}
		id, err := admin.Issue(ctx, tenant)
		if err != nil {
			return err
		}
		note = tokens.IssuedNote(id, tenant)
		return nil
	})
	return note, err
}

func (a *Admin) Revoke(ctx context.Context, out tokenadmin.Output, id credential.ID) (string, error) {
	note := ""
	err := a.withConn(ctx, func(conn *natsjs.Conn) error {
		admin, err := tokens.OpenAdmin(ctx, conn, a.deps(out))
		if err != nil {
			return err
		}
		revocation, err := admin.Revoke(ctx, id)
		if err != nil {
			return err
		}
		note = tokens.RevocationNote(id, revocation)
		return nil
	})
	return note, err
}

func (a *Admin) List(ctx context.Context, out tokenadmin.Output) ([]credential.Grant, string, error) {
	var listing tokenadmin.Listing
	err := a.withConn(ctx, func(conn *natsjs.Conn) error {
		admin, err := tokens.OpenAdmin(ctx, conn, a.deps(out))
		if err != nil {
			return err
		}
		listing, err = admin.List(ctx)
		return err
	})
	return listing.Grants, tokens.InvalidEntriesNote(listing.Invalid), err
}

func (a *Admin) Refuse(ctx context.Context, err error) (rolestack.ExitCode, error) {
	return refusal(ctx, err, a.InboxPrefixEnv)
}

func (a *Admin) deps(out tokenadmin.Output) tokens.AdminDeps {
	return tokens.AdminDeps{
		Output: out,
		Random: a.Random,
		Clock:  a.Clock,
	}
}

func (a *Admin) withConn(ctx context.Context, action func(conn *natsjs.Conn) error) error {
	conn, err := natsjs.DialChecked(ctx, a.NATS, rights.TokensGuards)
	if err != nil {
		return err
	}
	actionErr := action(conn)
	return errors.Join(actionErr, closeConn(ctx, conn, a.Notes))
}

func closeConn(ctx context.Context, conn connCloser, notes io.Writer) error {
	closeErr := conn.Close(ctx)
	if closeErr == nil {
		return nil
	}
	if _, err := fmt.Fprintf(notes, "close the NATS connection: %v\n", closeErr); err != nil {
		return fmt.Errorf("write to stderr: %w", err)
	}
	return nil
}

func refusal(ctx context.Context, err error, inboxPrefixEnv string) (rolestack.ExitCode, error) {
	return natsexit.Render(ctx, err, &natsexit.Rendering{
		Stage:          stage,
		InboxPrefixEnv: inboxPrefixEnv,
		Prefix:         failurePrefix,
		HintBreak:      hintBreak,
		FallbackHint:   tokens.Hint(err),
	})
}
