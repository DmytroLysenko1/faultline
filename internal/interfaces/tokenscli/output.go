package tokenscli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/regularfile"
)

const (
	tokenFileMode  = 0o600
	tokenFileFlags = os.O_CREATE | os.O_EXCL | os.O_WRONLY
	sharedModeBits = 0o077

	hintRemoveFile = "remove %s if it is empty"
)

var (
	errSharedStdout = errors.New("pass --output-file <path> instead of --stdout")
	errCanceledShow = errors.New("the command was stopped before the token was shown")
)

type tokenFile interface {
	io.Writer
	Sync() error
	Close() error
}

type output struct {
	config  *Config
	path    string
	file    tokenFile
	syncDir func(path string) error
}

type createFunc func(path string) (tokenFile, error)

func openOutput(path string, config *Config) (*output, error) {
	return createOutput(path, config, createTokenFile)
}

func createOutput(path string, config *Config, create createFunc) (*output, error) {
	out := &output{
		config:  config,
		path:    path,
		syncDir: syncDirectory,
	}
	if path == "" {
		return out, nil
	}
	file, err := create(path)
	if err != nil {
		return nil, createError(path, err)
	}
	out.file = file
	return out, nil
}

func createTokenFile(path string) (tokenFile, error) {
	file, err := os.OpenFile( //nolint:gosec // G304: the operator names the token file
		path,
		tokenFileFlags,
		tokenFileMode,
	)
	if err != nil {
		return nil, fmt.Errorf("create %s: %w", path, err)
	}
	return file, nil
}

func createError(path string, err error) error {
	created := err
	if errors.Is(err, fs.ErrExist) {
		created = fmt.Errorf("%w; "+hintRemoveFile, created, path)
	}
	return regularfile.OperatorRefusal(created)
}

func privateStdout(stdout *os.File) error {
	info, err := stdout.Stat()
	if err != nil {
		return fmt.Errorf("stat stdout: %w", err)
	}
	if info.Mode().IsRegular() && info.Mode().Perm()&sharedModeBits != 0 {
		shared := fmt.Errorf("stdout is a file with mode %s that others can read: %w", info.Mode().Perm(), errSharedStdout)
		return fielderr.Refused(shared)
	}
	return nil
}

func syncDirectory(path string) error {
	directory, err := os.Open(path) //nolint:gosec // G304: the directory of the token file the operator named
	if err != nil {
		return fmt.Errorf("open %s: %w", path, err)
	}
	if err := errors.Join(directory.Sync(), directory.Close()); err != nil {
		return fmt.Errorf("sync %s: %w", path, err)
	}
	return nil
}

func (o *output) Announce(_ context.Context, id credential.ID, tenant string) error {
	if _, err := fmt.Fprintf(o.config.Stderr, "issuing ingest token %s for tenant %s\n", id, tenant); err != nil {
		return fmt.Errorf("announce on stderr: %w", err)
	}
	return nil
}

func (o *output) Show(ctx context.Context, token credential.IngestToken) error {
	if err := ctx.Err(); err != nil {
		return canceledShow(err)
	}
	shown := credential.Reveal(token) + "\n"
	if o.file == nil {
		return showOnStdout(ctx, o.config.Stdout, shown)
	}
	return o.showInFile(shown)
}

func (o *output) showInFile(shown string) error {
	file := o.file
	o.file = nil
	if err := o.storeDurably(file, shown); err != nil {
		return errors.Join(fmt.Errorf("write %s: %w", o.path, err), os.Remove(o.path))
	}
	return nil
}

func (o *output) storeDurably(file tokenFile, shown string) error {
	if err := writeDurably(file, shown); err != nil {
		return err
	}
	return o.syncDir(filepath.Dir(o.path))
}

func writeDurably(file tokenFile, shown string) error {
	if _, err := io.WriteString(file, shown); err != nil {
		return errors.Join(err, file.Close())
	}
	if err := file.Sync(); err != nil {
		return errors.Join(err, file.Close())
	}
	return file.Close()
}

func (o *output) release() error {
	if o.file == nil {
		return nil
	}
	file := o.file
	o.file = nil
	if err := errors.Join(file.Close(), os.Remove(o.path)); err != nil {
		return fmt.Errorf("remove the unused %s: %w", o.path, err)
	}
	return nil
}

func canceledShow(cause error) error {
	return fmt.Errorf("show the token: %w", errors.Join(errCanceledShow, cause))
}

func showOnStdout(ctx context.Context, stdout io.Writer, shown string) error {
	finished, err := ctxtime.FinishedWithin(ctx, func() error {
		if _, err := io.WriteString(stdout, shown); err != nil {
			return fmt.Errorf("show on stdout: %w", err)
		}
		return nil
	})
	if !finished {
		return canceledShow(err)
	}
	return shownOnStdout(ctx, err)
}

func shownOnStdout(ctx context.Context, writeErr error) error {
	if err := ctx.Err(); err != nil {
		return canceledShow(err)
	}
	return writeErr
}

func (o *output) list(grants []credential.Grant) error {
	for index := range grants {
		grant := &grants[index]
		issuedAt := grant.IssuedAt.UTC().Format(time.RFC3339)
		_, err := fmt.Fprintf(o.config.Stdout, "%s\t%s\t%s\n", grant.ID, grant.Tenant, issuedAt)
		if err != nil {
			return fmt.Errorf("list on stdout: %w", err)
		}
	}
	return nil
}

func (o *output) note(text string) error {
	if _, err := fmt.Fprintln(o.config.Stderr, text); err != nil {
		return fmt.Errorf("write to stderr: %w", err)
	}
	return nil
}
