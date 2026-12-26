package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"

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
	errIssuedBefore   = errors.New("holds issued accounts, and new ones would hide the journal, the checkpoints " +
		"and the tokens: keep these files or pass a new -out")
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
	if err := refuseIssued(dir); err != nil {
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
		return err
	}
	err := os.Mkdir(dir, directoryMode)
	if err == nil {
		return nil
	}
	if !errors.Is(err, fs.ErrExist) {
		return err
	}
	return checkDirectory(dir)
}

func checkDirectory(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode().Perm()&^directoryMode != 0 {
		return fmt.Errorf("%s %s: %w", dir, info.Mode(), errLooseOutputDir)
	}
	return nil
}

func refuseIssued(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	if slices.ContainsFunc(entries, isIssued) {
		return fmt.Errorf("%s %w", dir, errIssuedBefore)
	}
	return nil
}

func isIssued(entry fs.DirEntry) bool {
	return entry.Name() == confFile || filepath.Ext(entry.Name()) == credsExtension
}

func writeFile(path string, data []byte) error {
	file, err := os.OpenFile(filepath.Clean(path), os.O_WRONLY|os.O_CREATE|os.O_EXCL, fileMode)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(data)
	return errors.Join(writeErr, file.Close())
}
