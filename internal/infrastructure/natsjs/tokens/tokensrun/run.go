package tokensrun

import (
	"context"
	"errors"
	"io"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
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

type Config struct {
	Stdout         io.Writer
	Stderr         io.Writer
	Clock          rolestack.Clock
	Random         io.Reader
	InboxPrefixEnv string
}

type connCloser interface {
	Close(ctx context.Context) error
}

type command struct {
	parse func(env *Env, args []string) (Request, error)
	run   func(ctx context.Context, conn *natsjs.Conn, request *Request, out *output) error
}

func actions() map[actionName]command {
	return map[actionName]command{
		actionInit: {
			parse: parseBucketAction,
			run:   initTokens,
		},
		actionIssue: {
			parse: parseIssue,
			run:   issueToken,
		},
		actionRevoke: {
			parse: parseRevoke,
			run:   revokeToken,
		},
		actionList: {
			parse: parsePlain,
			run:   listTokens,
		},
	}
}

func Run(ctx context.Context, request *Request, config *Config) (rolestack.ExitCode, error) {
	if request.action.run == nil {
		return rolestack.ExitConfig, errUsage
	}
	out, err := openOutput(request.File, config)
	if err != nil {
		return rolestack.ExitConfig, err
	}
	if err := errors.Join(runAction(ctx, request, out), out.release()); err != nil {
		return refusal(ctx, err, config.InboxPrefixEnv)
	}
	return rolestack.ExitOK, nil
}

func runAction(ctx context.Context, request *Request, out *output) error {
	conn, err := natsjs.DialChecked(ctx, request.NATS, rights.TokensGuards)
	if err != nil {
		return err
	}
	actionErr := request.action.run(ctx, conn, request, out)
	return errors.Join(actionErr, closeConn(ctx, conn, out))
}

func closeConn(ctx context.Context, conn connCloser, out *output) error {
	closeErr := conn.Close(ctx)
	if closeErr == nil {
		return nil
	}
	return out.note("close the NATS connection: %v", closeErr)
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

func initTokens(ctx context.Context, conn *natsjs.Conn, request *Request, out *output) error {
	report, err := tokens.InitBucket(ctx, conn, request.Replicas, out.adminDeps().Clock)
	if err != nil {
		return err
	}
	return out.note("%s", report)
}

func issueToken(ctx context.Context, conn *natsjs.Conn, request *Request, out *output) error {
	admin, err := tokens.OpenIssuer(ctx, conn, request.Replicas, out.adminDeps())
	if err != nil {
		return err
	}
	id, err := admin.Issue(ctx, request.Tenant)
	if err != nil {
		return err
	}
	return out.note("%s", tokens.IssuedNote(id, request.Tenant))
}

func revokeToken(ctx context.Context, conn *natsjs.Conn, request *Request, out *output) error {
	admin, err := tokens.OpenAdmin(ctx, conn, out.adminDeps())
	if err != nil {
		return err
	}
	revocation, err := admin.Revoke(ctx, request.ID)
	if err != nil {
		return err
	}
	return out.note("%s", tokens.RevocationNote(request.ID, revocation))
}

func listTokens(ctx context.Context, conn *natsjs.Conn, _ *Request, out *output) error {
	admin, err := tokens.OpenAdmin(ctx, conn, out.adminDeps())
	if err != nil {
		return err
	}
	grants, err := admin.List(ctx)
	if err != nil {
		return err
	}
	return out.list(grants)
}
