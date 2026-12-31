package tokenscli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/tokenadmin"
	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
)

const (
	usagePrefix      = "usage: faultline tokens "
	synopsisBreak    = " | "
	actionNamesBreak = "|"
)

type tokenAdmin interface { //nolint:interfacebloat // one method for each command of faultline tokens
	Init(ctx context.Context, replicas int) (string, error)
	Issue(ctx context.Context, out tokenadmin.Output, replicas int, tenant string) (string, error)
	Revoke(ctx context.Context, out tokenadmin.Output, id credential.ID) (string, error)
	List(ctx context.Context, out tokenadmin.Output) ([]credential.Grant, string, error)
}

type refuser interface {
	Refuse(ctx context.Context, err error) (rolestack.ExitCode, error)
}

type Config struct {
	Stdout  io.Writer
	Stderr  io.Writer
	Admin   tokenAdmin
	Refusal refuser
}

type command struct {
	name     actionName
	synopsis string
	parse    func(env *Env, args []string) (Request, error)
	run      func(ctx context.Context, admin tokenAdmin, request *Request, out *output) error
}

func actions() []command {
	return []command{
		{
			name:     actionInit,
			synopsis: string(actionInit),
			parse:    parseBucketAction,
			run:      initTokens,
		},
		{
			name:     actionIssue,
			synopsis: string(actionIssue) + " [--tenant <tenant>] (--output-file <path> | --stdout)",
			parse:    parseIssue,
			run:      issueToken,
		},
		{
			name:     actionRevoke,
			synopsis: string(actionRevoke) + " <id>",
			parse:    parseRevoke,
			run:      revokeToken,
		},
		{
			name:     actionList,
			synopsis: string(actionList),
			parse:    parsePlain,
			run:      listTokens,
		},
	}
}

func lookup(name actionName) (command, bool) {
	known := actions()
	index := slices.IndexFunc(known, func(candidate command) bool {
		return candidate.name == name
	})
	if index < 0 {
		return command{}, false
	}
	return known[index], true
}

func Usage() string {
	synopses := make([]string, 0, len(actions()))
	for _, action := range actions() {
		synopses = append(synopses, action.synopsis)
	}
	return usagePrefix + strings.Join(synopses, synopsisBreak)
}

func ActionNames() string {
	names := make([]string, 0, len(actions()))
	for _, action := range actions() {
		names = append(names, string(action.name))
	}
	return strings.Join(names, actionNamesBreak)
}

func Run(ctx context.Context, request *Request, config *Config) (rolestack.ExitCode, error) {
	if request.action.run == nil {
		refused := errUsage()
		return rolestack.RefusalCode(refused), refused
	}
	out, err := openOutput(request.File, config)
	if err != nil {
		return rolestack.RefusalCode(err), err
	}
	if err := errors.Join(request.action.run(ctx, config.Admin, request, out), out.release()); err != nil {
		return config.Refusal.Refuse(ctx, err)
	}
	return rolestack.ExitOK, nil
}

func printUsage(_ context.Context, _ tokenAdmin, _ *Request, out *output) error {
	if _, err := fmt.Fprintln(out.config.Stdout, Usage()); err != nil {
		return fmt.Errorf("usage on stdout: %w", err)
	}
	return nil
}

func initTokens(ctx context.Context, admin tokenAdmin, request *Request, out *output) error {
	report, err := admin.Init(ctx, request.Replicas)
	if err != nil {
		return err
	}
	return out.note(report)
}

func issueToken(ctx context.Context, admin tokenAdmin, request *Request, out *output) error {
	note, err := admin.Issue(ctx, out, request.Replicas, request.Tenant)
	if err != nil {
		return err
	}
	return out.note(note)
}

func revokeToken(ctx context.Context, admin tokenAdmin, request *Request, out *output) error {
	note, err := admin.Revoke(ctx, out, request.ID)
	if err != nil {
		return err
	}
	return out.note(note)
}

func listTokens(ctx context.Context, admin tokenAdmin, _ *Request, out *output) error {
	grants, note, err := admin.List(ctx, out)
	if err != nil {
		return err
	}
	if err := out.list(grants); err != nil {
		return err
	}
	if note == "" {
		return nil
	}
	return out.note(note)
}
