package fielderr_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
)

const (
	fieldPairing   fielderr.Name = "owner.Pairing"
	fieldTombstone fielderr.Name = "owner.Tombstone"
	fieldCAFile    fielderr.Name = "owner.CAFile"
	fieldCertFile  fielderr.Name = "owner.CertFile"
)

var (
	errRule = errors.New("rule broken")
	errKind = errors.New("invalid owner")
)

var renames = map[fielderr.Name]fielderr.Name{
	fieldPairing:   "renamed.Pairing",
	fieldTombstone: "renamed.Tombstone",
	fieldCAFile:    "renamed.CAFile",
	fieldCertFile:  "renamed.CertFile",
}

func renamed(name fielderr.Name) fielderr.Name {
	return renames[name]
}

func TestAFieldErrorRendersItsFieldItsBoundAndWhatToSetInstead(t *testing.T) {
	tests := []struct {
		name        string
		args        *fielderr.Error
		want        string
		wantRenamed string
	}{
		{
			name: "field only",
			args: &fielderr.Error{
				Field: fieldTombstone,
				Err:   errRule,
			},
			want:        "owner.Tombstone: rule broken",
			wantRenamed: "renamed.Tombstone: rule broken",
		},
		{
			name: "bound",
			args: &fielderr.Error{
				Field: fieldTombstone,
				Err:   errRule,
				Bound: fielderr.Bound{
					Field: fieldPairing,
					Value: "30s",
				},
			},
			want:        "owner.Tombstone: rule broken owner.Pairing (30s)",
			wantRenamed: "renamed.Tombstone: rule broken renamed.Pairing (30s)",
		},
		{
			name: "bound without a value names only the field",
			args: &fielderr.Error{
				Field: fieldCertFile,
				Err:   errRule,
				Bound: fielderr.Bound{
					Field: fieldCAFile,
				},
			},
			want:        "owner.CertFile: rule broken owner.CAFile",
			wantRenamed: "renamed.CertFile: rule broken renamed.CAFile",
		},
		{
			name: "one field to set instead",
			args: &fielderr.Error{
				Field:      fieldPairing,
				Err:        errRule,
				SetInstead: []fielderr.Name{fieldCAFile},
			},
			want:        "owner.Pairing: rule broken set owner.CAFile",
			wantRenamed: "renamed.Pairing: rule broken set renamed.CAFile",
		},
		{
			name: "two fields to set instead",
			args: &fielderr.Error{
				Field:      fieldPairing,
				Err:        errRule,
				SetInstead: []fielderr.Name{fieldCAFile, fieldCertFile},
			},
			want:        "owner.Pairing: rule broken set owner.CAFile and owner.CertFile",
			wantRenamed: "renamed.Pairing: rule broken set renamed.CAFile and renamed.CertFile",
		},
		{
			name: "no field",
			args: &fielderr.Error{
				Err: errRule,
			},
			want:        "rule broken",
			wantRenamed: "rule broken",
		},
		{
			name: "a field without a rule",
			args: &fielderr.Error{
				Field: fieldPairing,
			},
			want:        "owner.Pairing: invalid",
			wantRenamed: "renamed.Pairing: invalid",
		},
		{
			name:        "neither a field nor a rule",
			args:        &fielderr.Error{},
			want:        "invalid",
			wantRenamed: "invalid",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, tt.args.Error()); diff != "" {
				t.Errorf("Error mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tt.wantRenamed, tt.args.Render(renamed)); diff != "" {
				t.Errorf("Render mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAFieldErrorUnwrapsToItsRuleItsKindAndTheConfigRefusal(t *testing.T) {
	err := error(&fielderr.Error{
		Field: fieldPairing,
		Err:   errRule,
		Kind:  errKind,
	})
	for _, want := range []error{errRule, errKind, fielderr.ErrConfig} {
		if !errors.Is(err, want) {
			t.Errorf("errors.Is(%v, %v) = false", err, want)
		}
	}
}

func TestAFieldErrorWithoutARuleOrKindIsStillAConfigRefusal(t *testing.T) {
	err := error(&fielderr.Error{
		Field: fieldPairing,
	})
	if !errors.Is(err, fielderr.ErrConfig) {
		t.Fatalf("errors.Is(%v, ErrConfig) = false", err)
	}
}

func TestANamedErrorNamesItsCauseWithoutMarkingIt(t *testing.T) {
	tests := []struct {
		name       string
		args       error
		want       string
		wantConfig bool
	}{
		{
			name: "a cause without the mark stays without it",
			args: &fielderr.NamedError{
				Field: fieldPairing,
				Err:   errRule,
			},
			want:       "owner.Pairing: rule broken",
			wantConfig: false,
		},
		{
			name: "a cause with the mark keeps it",
			args: &fielderr.NamedError{
				Field: fieldPairing,
				Err: &fielderr.Error{
					Err: errRule,
				},
			},
			want:       "owner.Pairing: rule broken",
			wantConfig: true,
		},
		{
			name: "no cause",
			args: &fielderr.NamedError{
				Field: fieldPairing,
			},
			want:       "owner.Pairing: invalid",
			wantConfig: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, tt.args.Error()); diff != "" {
				t.Errorf("text (-want +got):\n%s", diff)
			}
			if got := errors.Is(tt.args, fielderr.ErrConfig); got != tt.wantConfig {
				t.Errorf("errors.Is(%v, ErrConfig) = %t, want %t", tt.args, got, tt.wantConfig)
			}
		})
	}
}

func TestLeavesWalkEveryBranchOfAJoinedTree(t *testing.T) {
	pairing := &fielderr.Error{
		Field: fieldPairing,
		Err:   errRule,
	}
	tombstone := &fielderr.Error{
		Field: fieldTombstone,
		Err:   errRule,
	}
	caFile := &fielderr.Error{
		Field: fieldCAFile,
		Err:   errRule,
	}
	tests := []struct {
		name string
		args error
		want []string
	}{
		{
			name: "nil",
			args: nil,
			want: nil,
		},
		{
			name: "one field error",
			args: pairing,
			want: []string{"owner.Pairing: rule broken"},
		},
		{
			name: "a wrapped field error",
			args: wrap(pairing),
			want: []string{"owner.Pairing: rule broken"},
		},
		{
			name: "nested joins keep their order",
			args: errors.Join(pairing, errors.Join(tombstone, wrap(caFile))),
			want: []string{
				"owner.Pairing: rule broken",
				"owner.Tombstone: rule broken",
				"owner.CAFile: rule broken",
			},
		},
		{
			name: "a join wrapped in context loses no branch",
			args: fmt.Errorf("context: %w", errors.Join(pairing, wrap(errors.Join(tombstone, caFile)))),
			want: []string{
				"owner.Pairing: rule broken",
				"owner.Tombstone: rule broken",
				"owner.CAFile: rule broken",
			},
		},
		{
			name: "a field error whose rule is a join stays one leaf",
			args: wrap(&fielderr.Error{
				Field: fieldPairing,
				Err:   errors.Join(errRule, errRule),
			}),
			want: []string{"owner.Pairing: rule broken\nrule broken"},
		},
		{
			name: "a join under an error that only renders like a field error loses no branch",
			args: &rendering{
				err: errors.Join(pairing, tombstone),
			},
			want: []string{
				"owner.Pairing: rule broken",
				"owner.Tombstone: rule broken",
			},
		},
		{
			name: "a named error is one leaf under its own name, whatever it wraps",
			args: errors.Join(pairing, wrap(&fielderr.NamedError{
				Field: fieldTombstone,
				Err:   caFile,
			})),
			want: []string{
				"owner.Pairing: rule broken",
				"owner.Tombstone: owner.CAFile: rule broken",
			},
		},
		{
			name: "a wrapped error that is not a field error keeps its whole text",
			args: fmt.Errorf("context: %w", errRule),
			want: []string{"context: rule broken"},
		},
		{
			name: "a leaf that is not a field error keeps its text without a field",
			args: errors.Join(pairing, errors.New("not a field error")),
			want: []string{
				"owner.Pairing: rule broken",
				"not a field error",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, fielderrtest.Render(tt.args)); diff != "" {
				t.Errorf("leaves mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestEveryLeafIsTheFieldErrorItself(t *testing.T) {
	pairing := &fielderr.Error{
		Field: fieldPairing,
		Err:   errRule,
	}
	leaves := fielderr.Leaves(errors.Join(wrap(pairing)))
	if len(leaves) != 1 || leaves[0] != pairing {
		t.Fatalf("Leaves = %v, want the field error itself", leaves)
	}
}

func TestNodesKeepEveryOriginalNodeSoOnlyItsOwnerMarksIt(t *testing.T) {
	named := &fielderr.NamedError{
		Field: fieldTombstone,
		Err:   errRule,
	}
	pairing := &fielderr.Error{
		Field: fieldPairing,
		Err:   errRule,
	}
	wrappedNamed := wrap(named)
	unmarked := wrap(errRule)

	nodes := fielderr.Nodes(fmt.Errorf("context: %w", errors.Join(pairing, wrappedNamed, unmarked)))

	if diff := cmp.Diff([]error{pairing, wrappedNamed, unmarked}, nodes, cmpopts.EquateErrors()); diff != "" {
		t.Fatalf("Nodes (-want +got):\n%s", diff)
	}
	marks := []bool{
		errors.Is(nodes[0], fielderr.ErrConfig),
		errors.Is(nodes[1], fielderr.ErrConfig),
		errors.Is(nodes[2], fielderr.ErrConfig),
	}
	if diff := cmp.Diff([]bool{true, false, false}, marks); diff != "" {
		t.Errorf("config marks (-want +got):\n%s", diff)
	}
	if got := fielderr.Nodes(nil); got != nil {
		t.Errorf("Nodes(nil) = %v, want nil", got)
	}
}

func TestALeafNamesTheFieldOfItsNode(t *testing.T) {
	pairing := &fielderr.Error{
		Field: fieldPairing,
		Err:   errRule,
	}
	tests := []struct {
		name string
		args error
		want fielderr.Name
	}{
		{
			name: "a wrapped field error",
			args: wrap(pairing),
			want: fieldPairing,
		},
		{
			name: "a wrapped named error",
			args: wrap(&fielderr.NamedError{
				Field: fieldTombstone,
				Err:   errRule,
			}),
			want: fieldTombstone,
		},
		{
			name: "an error without a field",
			args: wrap(errRule),
			want: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			leaf := fielderr.Leaf(tt.args)

			if leaf.Field != tt.want {
				t.Errorf("Leaf(%v).Field = %q, want %q", tt.args, leaf.Field, tt.want)
			}
			if !errors.Is(leaf, errRule) {
				t.Errorf("Leaf(%v) = %v, want its rule kept", tt.args, leaf)
			}
		})
	}
}

func TestARefusalReadsAsItsCauseAndCarriesTheConfigMark(t *testing.T) {
	refusal := fielderr.Refused(errRule)

	if diff := cmp.Diff(errRule.Error(), refusal.Error()); diff != "" {
		t.Errorf("message (-want +got):\n%s", diff)
	}
	if !errors.Is(refusal, errRule) || !errors.Is(refusal, fielderr.ErrConfig) {
		t.Errorf("Refused = %v, want it to wrap %v and carry ErrConfig", refusal, errRule)
	}
	if refusal := fielderr.Refused(nil); refusal != nil {
		t.Errorf("Refused(nil) = %v, want nil", refusal)
	}
}

func TestWithinAddsTheKindToEveryLeafAndKeepsItsOwn(t *testing.T) {
	errOuter := errors.New("invalid outer options")
	pairing := &fielderr.Error{
		Field: fieldPairing,
		Err:   errRule,
		Kind:  errKind,
	}
	tombstone := &fielderr.Error{
		Field: fieldTombstone,
		Err:   errRule,
	}

	err := fielderr.Within(errors.Join(pairing, wrap(tombstone)), errOuter)

	want := []string{
		"owner.Pairing: rule broken",
		"owner.Tombstone: rule broken",
	}
	if diff := cmp.Diff(want, fielderrtest.Render(err)); diff != "" {
		t.Errorf("refusals (-want +got):\n%s", diff)
	}
	for _, leaf := range fielderr.Leaves(err) {
		if !errors.Is(leaf, errOuter) || !errors.Is(leaf, fielderr.ErrConfig) {
			t.Errorf("leaf %v lost the outer kind or the config mark", leaf)
		}
	}
	if !errors.Is(fielderr.Leaves(err)[0], errKind) {
		t.Errorf("first leaf lost its own kind")
	}
	if errors.Is(pairing, errOuter) || errors.Is(tombstone, errOuter) {
		t.Errorf("Within changed the caller's errors: %v, %v", pairing.Kind, tombstone.Kind)
	}
	if got := fielderr.Within(nil, errOuter); got != nil {
		t.Errorf("Within(nil) = %v, want nil", got)
	}
}

func wrap(err error) error {
	return &wrapped{
		err: err,
	}
}

type wrapped struct {
	err error
}

func (w *wrapped) Error() string {
	return "wrapped: " + w.err.Error()
}

func (w *wrapped) Unwrap() error {
	return w.err
}

type rendering struct {
	err error
}

func (r *rendering) Error() string {
	return r.err.Error()
}

func (r *rendering) Unwrap() error {
	return r.err
}

func (r *rendering) Render(func(name fielderr.Name) fielderr.Name) string {
	return r.err.Error()
}

func TestOneOfTwoFieldsSetAloneRequiresTheOther(t *testing.T) {
	type args struct {
		caFile   string
		certFile string
	}
	tests := []struct {
		name    string
		args    args
		want    string
		wantErr error
	}{
		{
			name: "neither set",
			args: args{},
		},
		{
			name: "both set",
			args: args{
				caFile:   "ca.pem",
				certFile: "cert.pem",
			},
		},
		{
			name: "only the first set",
			args: args{
				caFile: "ca.pem",
			},
			want:    "owner.CertFile: required with owner.CAFile",
			wantErr: fielderr.ErrRequiredWith,
		},
		{
			name: "only the second set",
			args: args{
				certFile: "cert.pem",
			},
			want:    "owner.CAFile: required with owner.CertFile",
			wantErr: fielderr.ErrRequiredWith,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := fielderr.RequiredTogether(fieldCAFile, tt.args.caFile, fieldCertFile, tt.args.certFile)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, difftest.ErrText(err)); diff != "" {
				t.Errorf("message mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
