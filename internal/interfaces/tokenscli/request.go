package tokenscli

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"golang.org/x/term"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

type actionName string

const (
	actionInit   actionName = "init"
	actionIssue  actionName = "issue"
	actionRevoke actionName = "revoke"
	actionList   actionName = "list"

	flagTenant     = "tenant"
	flagOutputFile = "output-file"
	flagStdout     = "stdout"

	FieldTenant fielderr.Name = "tokenscli.Tenant"
)

var (
	errUsage      = rolestack.ConfigRefusal(usageError{})
	errTwoOutputs = errors.New("pass only one of --output-file and --stdout")
	errNoOutput   = errors.New("stdout is not a terminal: pass --output-file <path> or --stdout")
)

type usageError struct{}

func (usageError) Error() string {
	return usage()
}

type Env struct {
	Replicas    func() (int, error)
	Tenant      func() (string, error)
	CheckTenant func(tenant string) error
	Connection  func() error
	Terminal    *os.File
}

type Request struct {
	action   command
	Replicas int
	Tenant   string
	File     string
	ID       credential.ID
}

func Parse(args []string, env *Env) (Request, error) {
	if len(args) == 0 {
		return Request{}, errUsage
	}
	command, known := lookup(actionName(args[0]))
	if !known {
		return Request{}, errUsage
	}
	request, err := command.parse(env, args[1:])
	request.action = command
	return request, errors.Join(err, env.Connection())
}

func parsePlain(_ *Env, args []string) (Request, error) {
	if len(args) > 0 {
		return Request{}, errUsage
	}
	return Request{}, nil
}

func parseBucketAction(env *Env, args []string) (Request, error) {
	request, err := parsePlain(env, args)
	replicas, replicasErr := env.Replicas()
	request.Replicas = replicas
	return request, errors.Join(err, replicasErr)
}

func parseRevoke(_ *Env, args []string) (Request, error) {
	if len(args) != 1 {
		return Request{}, errUsage
	}
	id, err := credential.ParseID(args[0])
	if err != nil {
		return Request{}, rolestack.ConfigRefusal(fmt.Errorf("revoke %q: %w", args[0], err))
	}
	return Request{
		ID: id,
	}, nil
}

func parseIssue(env *Env, args []string) (Request, error) {
	flags := flag.NewFlagSet(string(actionIssue), flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	tenant := flags.String(flagTenant, "", "")
	file := flags.String(flagOutputFile, "", "")
	stdout := flags.Bool(flagStdout, false, "")
	if err := flags.Parse(args); err != nil || flags.NArg() > 0 {
		return Request{}, errors.Join(errUsage, err)
	}
	replicas, replicasErr := env.Replicas()
	request := Request{
		Replicas: replicas,
		Tenant:   *tenant,
		File:     *file,
	}
	outputErr := outputChoice(env.Terminal, *file, *stdout)
	tenantErr := issueTenant(env, &request, isSet(flags, flagTenant))
	return request, errors.Join(outputErr, tenantErr, replicasErr)
}

func isSet(flags *flag.FlagSet, name string) bool {
	set := false
	flags.Visit(func(visited *flag.Flag) {
		set = set || visited.Name == name
	})
	return set
}

func outputChoice(stdout *os.File, file string, toStdout bool) error {
	switch {
	case file != "" && toStdout:
		return rolestack.ConfigRefusal(errTwoOutputs)
	case file != "":
		return nil
	case toStdout:
		return privateStdout(stdout)
	}
	return terminalOutput(stdout)
}

func terminalOutput(stdout *os.File) error {
	if !term.IsTerminal(int(stdout.Fd())) { //nolint:gosec // G115: a file descriptor fits an int
		return rolestack.ConfigRefusal(errNoOutput)
	}
	return nil
}

func issueTenant(env *Env, request *Request, flagged bool) error {
	if !flagged {
		return environmentTenant(env, request)
	}
	if err := env.CheckTenant(request.Tenant); err != nil {
		return rolestack.ConfigRefusal(fmt.Errorf("--%s: %w", flagTenant, err))
	}
	return nil
}

func environmentTenant(env *Env, request *Request) error {
	tenant, err := env.Tenant()
	request.Tenant = tenant
	if err != nil {
		return err
	}
	if err := env.CheckTenant(tenant); err != nil {
		return &fielderr.Error{
			Field: FieldTenant,
			Err:   err,
		}
	}
	return nil
}
