package demo_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.yaml.in/yaml/v3"
)

const (
	tokensPodCreated = "pods-created"
	tokensPodDeleted = "pods-deleted"
	tokensPodSpec    = "pod-manifest.json"
)

type tokensOutcome struct {
	Exit     int
	Stdout   string
	PodsLeft []string
}

type tokensPod struct {
	RestartPolicy         string `yaml:"restartPolicy"`
	ActiveDeadlineSeconds int    `yaml:"activeDeadlineSeconds"`
	podSpec               `yaml:",inline"`
}

type tokensPodShape struct {
	RestartPolicy         string
	ActiveDeadlineSeconds int
	Command               []string
	Hardening             hardening
	Secret                string
	SecretMode            int
	ReadOnly              bool
}

func (s demoShell) podsLeft(t *testing.T) []string {
	t.Helper()
	deleted := strings.Fields(s.readState(t, tokensPodDeleted))
	left := []string{}
	for _, pod := range strings.Fields(s.readState(t, tokensPodCreated)) {
		if !slices.Contains(deleted, pod) {
			left = append(left, pod)
		}
	}
	return left
}

func TestTheTokensWrapperPassesTheExitCodeAndStdoutAndLeavesNoPod(t *testing.T) {
	type args struct {
		command string
		failAt  string
	}
	tests := []struct {
		name string
		args args
		want tokensOutcome
	}{
		{
			name: "list prints the grants and exits 0",
			args: args{
				command: "list",
			},
			want: tokensOutcome{
				Exit:     0,
				Stdout:   "idother\tteam-b\t2026-11-27T00:00:00Z\n",
				PodsLeft: []string{},
			},
		},
		{
			name: "issue prints only the token on stdout, the id stays on stderr",
			args: args{
				command: "issue --tenant default --stdout",
			},
			want: tokensOutcome{
				Exit:     0,
				Stdout:   "token-of-idaaaaa2\n",
				PodsLeft: []string{},
			},
		},
		{
			name: "a wrong command line keeps the code 2 of faultline tokens",
			args: args{
				command: "issue --tenant default",
			},
			want: tokensOutcome{
				Exit:     2,
				Stdout:   "",
				PodsLeft: []string{},
			},
		},
		{
			name: "a revoke of an unknown id keeps the code 1 of faultline tokens",
			args: args{
				command: "revoke idunknown",
			},
			want: tokensOutcome{
				Exit:     1,
				Stdout:   "",
				PodsLeft: []string{},
			},
		},
		{
			name: "a pod that never gets ready fails and is still deleted",
			args: args{
				command: "list",
				failAt:  "pod_ready",
			},
			want: tokensOutcome{
				Exit:     1,
				Stdout:   "",
				PodsLeft: []string{},
			},
		},
		{
			name: "a pod that cannot be created fails without running the command",
			args: args{
				command: "list",
				failAt:  "pod_create",
			},
			want: tokensOutcome{
				Exit:     1,
				Stdout:   "",
				PodsLeft: []string{},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			shell := newDemoShell(t)
			exit, stdout := shell.run(t, "faultline_tokens "+tt.args.command+" 2>/dev/null", tt.args.failAt)
			got := tokensOutcome{
				Exit:     exit,
				Stdout:   stdout,
				PodsLeft: shell.podsLeft(t),
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("faultline_tokens %s (-want +got):\n%s", tt.args.command, diff)
			}
		})
	}
}

func TestTheTokensPodIsHardenedIdleAndShortLived(t *testing.T) {
	shell := newDemoShell(t)
	if exit, output := shell.run(t, "faultline_tokens list", ""); exit != 0 {
		t.Fatalf("faultline_tokens list exit = %d, want 0\nlog:\n%s", exit, output)
	}
	var pod struct {
		Spec tokensPod `yaml:"spec"`
	}
	if err := yaml.Unmarshal([]byte(shell.readState(t, tokensPodSpec)), &pod); err != nil {
		t.Fatalf("decode the tokens pod: %v", err)
	}
	noEscalation := false
	want := tokensPodShape{
		RestartPolicy:         "Never",
		ActiveDeadlineSeconds: 300,
		Command: []string{
			"/faultline",
			"idle",
		},
		Hardening: hardening{
			NoServiceAccountToken: true,
			PullsLocalImageOnly:   true,
			Pod: podContext{
				RunAsNonRoot: true,
				RunAsUser:    65532,
				RunAsGroup:   65532,
				FSGroup:      65532,
				SeccompProfile: struct {
					Type string `yaml:"type"`
				}{
					Type: "RuntimeDefault",
				},
			},
			Container: containerContext{
				AllowPrivilegeEscalation: &noEscalation,
				ReadOnlyRootFilesystem:   true,
				Capabilities: struct {
					Drop []string `yaml:"drop"`
				}{
					Drop: []string{"ALL"},
				},
			},
			Env: map[string]string{
				"NATS_URL":         "tls://nats:4222",
				"NATS_TLS_CA_FILE": "/nats-ca/ca.crt",
				"NATS_CREDS_FILE":  "/creds/tokens.creds",
			},
		},
		Secret:     "faultline-tokens-creds",
		SecretMode: ownerReadOnly,
		ReadOnly:   true,
	}
	spec := &pod.Spec.podSpec
	got := tokensPodShape{
		RestartPolicy:         pod.Spec.RestartPolicy,
		ActiveDeadlineSeconds: pod.Spec.ActiveDeadlineSeconds,
		Command:               spec.Containers[0].Command,
		Hardening:             hardeningOf(spec, spec.Containers[0].Resolve(nil)),
		Secret:                spec.secretAt(credsMount),
		SecretMode:            spec.secretModeAt(credsMount),
		ReadOnly:              !spec.writableAt(credsMount),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("tokens pod (-want +got):\n%s", diff)
	}
}
