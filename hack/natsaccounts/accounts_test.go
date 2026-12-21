package main

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/jwt/v2"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

const (
	looseMode     = 0o755
	looseFileMode = 0o644
	preloadOpen   = "resolver_preload: {"
	preloadClose  = "}"
	preloadSplit  = ": "
	outputDir     = "accounts"
	missingParent = "missing"
	symlinkTarget = "owner-only"
	isolatedRead  = "$JS.TOKENS.STREAM."
	infoOperation = "INFO.KV_ingest_tokens"
	getOperation  = "MSG.GET.KV_ingest_tokens"
)

type generatedSet struct {
	dir    string
	stdout string
}

func generated(t *testing.T) generatedSet {
	t.Helper()
	dir := filepath.Join(t.TempDir(), outputDir)
	var stdout, stderr bytes.Buffer
	if code := run([]string{"-out", dir}, &stdout, &stderr); code != exitOK {
		t.Fatalf("run = %d, want %d: %s", code, exitOK, stderr.String())
	}
	return generatedSet{
		dir:    dir,
		stdout: stdout.String(),
	}
}

func userNames() []string {
	return []string{
		rights.IngesterName,
		rights.ProcessorName,
		rights.AllName,
		rights.ProvisionerName,
		rights.TokensName,
	}
}

func TestABadCommandLineExitsWithTwo(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{
			name: "no output directory",
			args: nil,
		},
		{
			name: "an empty output directory",
			args: []string{"-out", ""},
		},
		{
			name: "an unknown flag",
			args: []string{"-seed", "x"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer

			code := run(tt.args, &stdout, &stderr)

			if code != exitBadInput {
				t.Errorf("run = %d, want %d", code, exitBadInput)
			}
			if stdout.Len() != 0 || stderr.Len() == 0 {
				t.Errorf("stdout %q, stderr %q: want only stderr", stdout.String(), stderr.String())
			}
		})
	}
}

func TestOnlyTheOwnerCanReadTheGeneratedFiles(t *testing.T) {
	tests := []struct {
		name    string
		prepare func(t *testing.T, dir string)
	}{
		{
			name: "a new directory",
			prepare: func(_ *testing.T, _ string) {
			},
		},
		{
			name: "a conf others could read",
			prepare: func(t *testing.T, dir string) {
				t.Helper()
				if err := os.Mkdir(dir, directoryMode); err != nil {
					t.Fatalf("Mkdir: %v", err)
				}
				if err := os.WriteFile(filepath.Join(dir, confFile), nil, looseFileMode); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), outputDir)
			tt.prepare(t, dir)
			var stdout, stderr bytes.Buffer

			if code := run([]string{"-out", dir}, &stdout, &stderr); code != exitOK {
				t.Fatalf("run = %d, want %d: %s", code, exitOK, stderr.String())
			}

			if diff := cmp.Diff(wantModes(), modesIn(t, dir)); diff != "" {
				t.Errorf("modes (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAnOutputDirectoryUnderMissingParentsIsCreated(t *testing.T) {
	dir := filepath.Join(t.TempDir(), missingParent, outputDir)
	var stdout, stderr bytes.Buffer

	if code := run([]string{"-out", dir}, &stdout, &stderr); code != exitOK {
		t.Fatalf("run = %d, want %d: %s", code, exitOK, stderr.String())
	}

	if diff := cmp.Diff(wantModes(), modesIn(t, dir)); diff != "" {
		t.Errorf("modes (-want +got):\n%s", diff)
	}
}

func TestADirectoryOthersCouldOpenIsRefusedAndLeftAsIs(t *testing.T) {
	tests := []struct {
		name    string
		args    func(t *testing.T, path string)
		want    fs.FileMode
		wantErr error
	}{
		{
			name: "a directory others could open",
			args: func(t *testing.T, path string) {
				if err := errors.Join(os.Mkdir(path, looseMode), os.Chmod(path, looseMode)); err != nil {
					t.Fatalf("prepare -out: %v", err)
				}
			},
			want:    fs.ModeDir | looseMode,
			wantErr: errLooseOutputDir,
		},
		{
			name: "a file only its owner can open",
			args: func(t *testing.T, path string) {
				if err := os.WriteFile(path, nil, directoryMode); err != nil {
					t.Fatalf("prepare -out: %v", err)
				}
			},
			want:    directoryMode,
			wantErr: errLooseOutputDir,
		},
		{
			name: "a symlink to a directory only its owner can open",
			args: func(t *testing.T, path string) {
				target := filepath.Join(filepath.Dir(path), symlinkTarget)
				if err := os.Mkdir(target, directoryMode); err != nil {
					t.Fatalf("prepare -out: %v", err)
				}
				filetest.LinkAt(t, path, target)
			},
			want:    fs.ModeSymlink,
			wantErr: errLooseOutputDir,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), outputDir)
			tt.args(t, dir)
			var stdout, stderr bytes.Buffer

			code := run([]string{"-out", dir}, &stdout, &stderr)

			if code != exitFailed {
				t.Errorf("run = %d, want %d", code, exitFailed)
			}
			if !strings.Contains(stderr.String(), tt.wantErr.Error()) {
				t.Errorf("stderr %q, want it to name %q", stderr.String(), tt.wantErr)
			}
			want := map[string]fs.FileMode{
				".": tt.want,
			}
			if diff := cmp.Diff(want, modesIn(t, dir)); diff != "" {
				t.Errorf("modes (-want +got):\n%s", diff)
			}
		})
	}
}

func wantModes() map[string]fs.FileMode {
	modes := map[string]fs.FileMode{
		".":      fs.ModeDir | directoryMode,
		confFile: fileMode,
	}
	for _, name := range userNames() {
		modes[name+credsExtension] = fileMode
	}
	return modes
}

func modesIn(t *testing.T, dir string) map[string]fs.FileMode {
	t.Helper()
	modes := map[string]fs.FileMode{}
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(dir, path)
		modes[relative] = info.Mode()
		if entry.Type() == fs.ModeSymlink {
			modes[relative] = fs.ModeSymlink
		}
		return err
	})
	if err != nil {
		t.Fatalf("WalkDir: %v", err)
	}
	return modes
}

func TestEveryUserGetsItsEnv(t *testing.T) {
	set := generated(t)
	var want strings.Builder
	for _, name := range userNames() {
		prefix := string(tokens.IsolatedAPIPrefix)
		if name == rights.TokensName {
			prefix = string(natsjs.LocalAPIPrefix)
		}
		want.WriteString("# " + name + "\nNATS_CREDS_FILE='" + filepath.Join(set.dir, name+credsExtension) +
			"'\nNATS_INBOX_PREFIX='_INBOX." + name + "'\nTOKENS_API_PREFIX='" + prefix + "'\n")
	}

	if diff := cmp.Diff(want.String(), set.stdout); diff != "" {
		t.Errorf("env (-want +got):\n%s", diff)
	}
}

func TestEveryRoleNameIsAValidInboxPrefix(t *testing.T) {
	for _, name := range userNames() {
		t.Run(name, func(t *testing.T) {
			prefix, err := natsjs.ParseInboxPrefix(natsjs.RoleInboxPrefix(name))
			if err != nil {
				t.Fatalf("ParseInboxPrefix: %v", err)
			}
			if diff := cmp.Diff("_INBOX."+name, prefix); diff != "" {
				t.Errorf("prefix (-want +got):\n%s", diff)
			}
		})
	}
}

type claimedRights struct {
	Account        string
	PublishDeny    []string
	SubscribeAllow []string
	SubscribeDeny  []string
}

func TestEveryUserClaimCarriesItsRights(t *testing.T) {
	set := generated(t)
	accountNames := accountNamesOf(t, set.dir)
	tokenDeny := []string{
		"$JS.API.STREAM.DELETE.KV_ingest_tokens",
		"$JS.API.STREAM.PURGE.KV_ingest_tokens",
		"$JS.API.STREAM.UPDATE.KV_ingest_tokens",
		"$JS.API.STREAM.CREATE.KV_ingest_tokens",
		"$JS.API.STREAM.RESTORE.KV_ingest_tokens",
		"$JS.API.STREAM.MSG.DELETE.KV_ingest_tokens",
		"$JS.API.STREAM.PEER.REMOVE.KV_ingest_tokens",
		"$JS.API.STREAM.PEER.EVACUATE.KV_ingest_tokens",
		"$JS.API.STREAM.LEADER.STEPDOWN.KV_ingest_tokens",
		"$JS.API.STREAM.CANCEL_MOVE.KV_ingest_tokens",
		"$KV.ingest_tokens.>",
		"$JS.API.ACCOUNT.>",
		"_INBOX.>",
	}
	monitorDeny := []string{
		"$SYS.REQ.ACCOUNT.>",
		"$SYS.REQ.SERVER.>",
	}
	roleDeny := slices.Concat(tokenDeny, []string{
		"$JS.API.STREAM.CREATE.*",
		"$JS.API.STREAM.UPDATE.*",
		"$JS.API.STREAM.DELETE.*",
		"$JS.API.STREAM.RESTORE.*",
		"$JS.API.STREAM.MSG.DELETE.*",
		"$JS.API.STREAM.PURGE.DLQ",
		"$JS.API.CONSUMER.DELETE.DLQ.*",
		"$JS.API.STREAM.PURGE.KV_leases",
		"$JS.API.CONSUMER.DELETE.KV_leases.*",
		"$JS.API.STREAM.PURGE.KV_checkpoint_pointers",
		"$JS.API.CONSUMER.DELETE.KV_checkpoint_pointers.*",
	}, monitorDeny)
	isolatedDeny := []string{
		"$JS.API.>",
		"$JS.TOKENS.>",
	}
	tests := []struct {
		name string
		want claimedRights
	}{
		{
			name: rights.IngesterName,
			want: claimedRights{
				Account:        appAccount,
				PublishDeny:    slices.Concat(roleDeny, []string{"$JS.API.STREAM.PURGE.*", "$JS.API.CONSUMER.DELETE.>"}),
				SubscribeAllow: []string{"_INBOX.ingester.>"},
				SubscribeDeny:  isolatedDeny,
			},
		},
		{
			name: rights.ProcessorName,
			want: claimedRights{
				Account:        appAccount,
				PublishDeny:    roleDeny,
				SubscribeAllow: []string{"_INBOX.processor.>"},
				SubscribeDeny:  isolatedDeny,
			},
		},
		{
			name: rights.AllName,
			want: claimedRights{
				Account:        appAccount,
				PublishDeny:    roleDeny,
				SubscribeAllow: []string{"_INBOX.all.>"},
				SubscribeDeny:  isolatedDeny,
			},
		},
		{
			name: rights.ProvisionerName,
			want: claimedRights{
				Account:        appAccount,
				PublishDeny:    slices.Concat(tokenDeny, monitorDeny),
				SubscribeAllow: []string{"_INBOX.provisioner.>"},
				SubscribeDeny:  isolatedDeny,
			},
		},
		{
			name: rights.TokensName,
			want: claimedRights{
				Account: tokensAccount,
				PublishDeny: []string{
					"$JS.API.STREAM.RESTORE.KV_ingest_tokens",
					"$JS.API.STREAM.MSG.DELETE.KV_ingest_tokens",
					"$JS.API.STREAM.PEER.REMOVE.KV_ingest_tokens",
					"$JS.API.STREAM.PEER.EVACUATE.KV_ingest_tokens",
					"$JS.API.STREAM.LEADER.STEPDOWN.KV_ingest_tokens",
					"$JS.API.STREAM.CANCEL_MOVE.KV_ingest_tokens",
					"$JS.API.ACCOUNT.>",
					"$SYS.REQ.ACCOUNT.>",
					"$SYS.REQ.SERVER.>",
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			claims := userClaims(t, filepath.Join(set.dir, tt.name+credsExtension))

			got := claimedRights{
				Account:        accountNames[claims.Issuer],
				PublishDeny:    claims.Pub.Deny,
				SubscribeAllow: claims.Sub.Allow,
				SubscribeDeny:  claims.Sub.Deny,
			}

			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("rights (-want +got):\n%s", diff)
			}
			if claims.Name != tt.name {
				t.Errorf("name = %q, want %q", claims.Name, tt.name)
			}
		})
	}
}

func userClaims(t *testing.T, path string) *jwt.UserClaims {
	t.Helper()
	creds, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	token, err := jwt.ParseDecoratedJWT(creds)
	if err != nil {
		t.Fatalf("ParseDecoratedJWT: %v", err)
	}
	claims, err := jwt.DecodeUserClaims(token)
	if err != nil {
		t.Fatalf("DecodeUserClaims: %v", err)
	}
	return claims
}

func preloadedAccounts(t *testing.T, dir string) map[string]*jwt.AccountClaims {
	t.Helper()
	conf, err := os.ReadFile(filepath.Join(dir, confFile))
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	_, body, found := strings.Cut(string(conf), preloadOpen)
	if !found {
		t.Fatalf("no %q in %s", preloadOpen, conf)
	}
	body, _, _ = strings.Cut(body, preloadClose)
	accounts := map[string]*jwt.AccountClaims{}
	for line := range strings.Lines(strings.TrimSpace(body)) {
		_, token, _ := strings.Cut(strings.TrimSpace(line), preloadSplit)
		claims, err := jwt.DecodeAccountClaims(token)
		if err != nil {
			t.Fatalf("DecodeAccountClaims: %v", err)
		}
		accounts[claims.Name] = claims
	}
	return accounts
}

func accountNamesOf(t *testing.T, dir string) map[string]string {
	t.Helper()
	names := map[string]string{}
	for name, claims := range preloadedAccounts(t, dir) {
		names[claims.Subject] = name
	}
	return names
}

type exported struct {
	Subject  string
	TokenReq bool
}

type imported struct {
	Subject      string
	LocalSubject string
	FromTokens   bool
	Activated    bool
}

func TestOnlyTheAppAccountImportsTheTokenReads(t *testing.T) {
	accounts := preloadedAccounts(t, generated(t).dir)
	home, app := accounts[tokensAccount], accounts[appAccount]

	var exports []exported
	for _, export := range home.Exports {
		exports = append(exports, exported{
			Subject:  string(export.Subject),
			TokenReq: export.TokenReq,
		})
	}
	var imports []imported
	for _, imported_ := range app.Imports {
		imports = append(imports, imported{
			Subject:      string(imported_.Subject),
			LocalSubject: string(imported_.LocalSubject),
			FromTokens:   imported_.Account == home.Subject,
			Activated:    activatedFor(imported_.Token, app.Subject, home.Subject),
		})
	}

	wantExports := []exported{
		{
			Subject:  natsjstest.StreamAPIPrefix + infoOperation,
			TokenReq: true,
		},
		{
			Subject:  natsjstest.StreamAPIPrefix + getOperation,
			TokenReq: true,
		},
	}
	if diff := cmp.Diff(wantExports, exports); diff != "" {
		t.Errorf("TOKENS exports (-want +got):\n%s", diff)
	}
	wantImports := []imported{
		{
			Subject:      natsjstest.StreamAPIPrefix + infoOperation,
			LocalSubject: isolatedRead + infoOperation,
			FromTokens:   true,
			Activated:    true,
		},
		{
			Subject:      natsjstest.StreamAPIPrefix + getOperation,
			LocalSubject: isolatedRead + getOperation,
			FromTokens:   true,
			Activated:    true,
		},
	}
	if diff := cmp.Diff(wantImports, imports); diff != "" {
		t.Errorf("APP imports (-want +got):\n%s", diff)
	}
	if len(accounts[systemAccount].Imports)+len(accounts[systemAccount].Exports) != 0 {
		t.Errorf("SYS carries imports or exports: %+v", accounts[systemAccount])
	}
}

func activatedFor(token, app, home string) bool {
	activation, err := jwt.DecodeActivationClaims(token)
	if err != nil {
		return false
	}
	return activation.Subject == app && activation.Issuer == home
}
