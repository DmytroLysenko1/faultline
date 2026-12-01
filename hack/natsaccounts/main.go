package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

const (
	exitOK         = 0
	exitFailed     = 1
	exitBadInput   = 2
	confFile       = "nats-accounts.conf"
	credsExtension = ".creds"
	directoryMode  = 0o700
	fileMode       = 0o600
	envTemplate    = "# %s\nNATS_CREDS_FILE='%s'\nNATS_INBOX_PREFIX='%s'\nTOKENS_API_PREFIX='%s'\n"
)

var (
	errNoOutput       = errors.New("-out is required")
	errLooseOutputDir = errors.New("exists and is not a directory only its owner can open, pass a new -out")
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("natsaccounts", flag.ContinueOnError)
	flags.SetOutput(stderr)
	out := flags.String("out", "", "directory for nats-accounts.conf and the user creds")
	if err := flags.Parse(args); err != nil {
		return exitBadInput
	}
	if *out == "" {
		return report(stderr, errNoOutput, exitBadInput)
	}
	if err := generate(*out, stdout); err != nil {
		return report(stderr, err, exitFailed)
	}
	return exitOK
}

func report(stderr io.Writer, err error, code int) int {
	if _, writeErr := fmt.Fprintln(stderr, err); writeErr != nil {
		return exitFailed
	}
	return code
}

func generate(dir string, stdout io.Writer) error {
	set, err := newAccounts()
	if err != nil {
		return err
	}
	if err := writeConf(dir, set); err != nil {
		return err
	}
	for _, issued := range set.users() {
		if err := writeUser(dir, issued, stdout); err != nil {
			return err
		}
	}
	return nil
}

func writeConf(dir string, set *accounts) error {
	conf, err := set.conf()
	if err != nil {
		return err
	}
	if err := writeDirectory(dir); err != nil {
		return err
	}
	return writeFile(filepath.Join(dir, confFile), []byte(conf))
}

func writeUser(dir string, issued *user, stdout io.Writer) error {
	creds, err := issued.creds()
	if err != nil {
		return err
	}
	path := filepath.Join(dir, issued.name+credsExtension)
	if err := writeFile(path, creds); err != nil {
		return err
	}
	inbox := natsjs.RoleInboxPrefix(issued.name)
	if _, err := fmt.Fprintf(stdout, envTemplate, issued.name, path, inbox, issued.apiPrefix); err != nil {
		return fmt.Errorf("print env of %s: %w", issued.name, err)
	}
	return nil
}

func writeDirectory(dir string) error {
	parent := filepath.Dir(dir)
	if err := os.MkdirAll(parent, directoryMode); err != nil {
		return fmt.Errorf("create %s: %w", parent, err)
	}
	err := os.Mkdir(dir, directoryMode)
	if err == nil {
		return nil
	}
	if !errors.Is(err, fs.ErrExist) {
		return fmt.Errorf("create %s: %w", dir, err)
	}
	return checkDirectory(dir)
}

func checkDirectory(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("inspect %s: %w", dir, err)
	}
	if !info.IsDir() || info.Mode().Perm()&^directoryMode != 0 {
		return fmt.Errorf("%s %s: %w", dir, info.Mode(), errLooseOutputDir)
	}
	return nil
}

func writeFile(path string, data []byte) error {
	if err := os.WriteFile(path, data, fileMode); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	if err := os.Chmod(path, fileMode); err != nil {
		return fmt.Errorf("restrict %s: %w", path, err)
	}
	return nil
}
