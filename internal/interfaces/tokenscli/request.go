package tokenscli

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"golang.org/x/term"

	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/pkg/cliusage"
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
	errTwoOutputs = errors.New("pass only one of --output-file and --stdout")
	errNoOutput   = errors.New("stdout is not a terminal: pass --output-file <path> or --stdout")
)

func errUsage() error {
	return cliusage.Refused(Usage())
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
	if helpAsked(args) {
		return helpRequest(), nil
	}
	if len(args) == 0 {
		return Request{}, errUsage()
	}
	action, known := lookup(actionName(args[0]))
	if !known {
		return Request{}, errUsage()
	}
	return parseAction(&action, env, args[1:])
}

func parseAction(action *command, env *Env, args []string) (Request, error) {
	if helpAsked(args) {
		return helpRequest(), nil
	}
	request, err := action.parse(env, args)
	if errors.Is(err, flag.ErrHelp) {
		return helpRequest(), nil
	}
	request.action = *action
	return request, errors.Join(err, env.Connection())
}

func helpRequest() Request {
	return Request{
		action: command{
			run: printUsage,
		},
	}
}

func helpAsked(args []string) bool {
	flags := silentFlags("")
	return errors.Is(flags.Parse(args), flag.ErrHelp)
}

func silentFlags(name string) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	return flags
}

func parsePlain(_ *Env, args []string) (Request, error) {
	if len(args) > 0 {
		return Request{}, errUsage()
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
	if len(args) == 0 {
		return Request{}, errUsage()
	}
	if helpAsked(args[1:]) {
		return Request{}, flag.ErrHelp
	}
	if len(args) > 1 {
		return Request{}, errUsage()
	}
	id, err := credential.ParseID(args[0])
	if err != nil {
		return Request{}, fielderr.Refused(fmt.Errorf("revoke %q: %w", args[0], err))
	}
	return Request{
		ID: id,
	}, nil
}

func parseIssue(env *Env, args []string) (Request, error) {
	flags := silentFlags(string(actionIssue))
	tenant := flags.String(flagTenant, "", "")
	file := flags.String(flagOutputFile, "", "")
	stdout := flags.Bool(flagStdout, false, "")
	if err := flags.Parse(args); err != nil || flags.NArg() > 0 {
		return Request{}, errors.Join(errUsage(), err)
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
		return fielderr.Refused(errTwoOutputs)
	case file != "":
		return nil
	case toStdout:
		return privateStdout(stdout)
	}
	return terminalOutput(stdout)
}

func terminalOutput(stdout *os.File) error {
	if !term.IsTerminal(int(stdout.Fd())) {
		return fielderr.Refused(errNoOutput)
	}
	return nil
}

func issueTenant(env *Env, request *Request, flagged bool) error {
	if !flagged {
		return environmentTenant(env, request)
	}
	if err := env.CheckTenant(request.Tenant); err != nil {
		return fielderr.Refused(fmt.Errorf("--%s: %w", flagTenant, err))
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
