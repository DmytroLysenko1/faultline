package fielderr_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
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

type namingError struct{}

func (namingError) Error() string {
	return "a rule read without its names"
}

func (namingError) TextWith(rename func(name fielderr.Name) fielderr.Name) string {
	return "lower " + string(rename(fieldPairing))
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
			name: "a rule that names fields of its own",
			args: &fielderr.Error{
				Err: namingError{},
			},
			want:        "lower owner.Pairing",
			wantRenamed: "lower renamed.Pairing",
		},
		{
			name: "a field whose rule names fields of its own",
			args: &fielderr.Error{
				Field: fieldTombstone,
				Err:   namingError{},
			},
			want:        "owner.Tombstone: lower owner.Pairing",
			wantRenamed: "renamed.Tombstone: lower renamed.Pairing",
		},
		{
			name: "a wrapped rule keeps the text of its wrapper",
			args: &fielderr.Error{
				Err: fmt.Errorf("context: %w", namingError{}),
			},
			want:        "context: a rule read without its names",
			wantRenamed: "context: a rule read without its names",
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

func TestAnUnmarkedErrorNamesItsCauseWithoutMarkingIt(t *testing.T) {
	tests := []struct {
		name       string
		args       error
		want       string
		wantConfig bool
	}{
		{
			name: "a cause without the mark stays without it",
			args: &fielderr.UnmarkedError{
				Field: fieldPairing,
				Err:   errRule,
			},
			want:       "owner.Pairing: rule broken",
			wantConfig: false,
		},
		{
			name: "a cause with the mark keeps it",
			args: &fielderr.UnmarkedError{
				Field: fieldPairing,
				Err: &fielderr.Error{
					Err: errRule,
				},
			},
			want:       "owner.Pairing: rule broken",
			wantConfig: true,
		},
		{
			name: "a cause that names fields of its own",
			args: &fielderr.UnmarkedError{
				Field: fieldTombstone,
				Err:   namingError{},
			},
			want: "owner.Tombstone: lower owner.Pairing",
		},
		{
			name: "no cause",
			args: &fielderr.UnmarkedError{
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
			args: errors.Join(pairing, wrap(&fielderr.UnmarkedError{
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
	named := &fielderr.UnmarkedError{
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

func TestLeavesAreOnlyTheFieldRefusals(t *testing.T) {
	pairing := &fielderr.Error{
		Field: fieldPairing,
		Err:   errRule,
	}
	tests := []struct {
		name string
		args error
		want []*fielderr.Error
	}{
		{
			name: "a wrapped field refusal",
			args: wrap(pairing),
			want: []*fielderr.Error{pairing},
		},
		{
			name: "an unmarked error under a field name is no refusal",
			args: wrap(&fielderr.UnmarkedError{
				Field: fieldTombstone,
				Err:   errRule,
			}),
			want: nil,
		},
		{
			name: "an error without a field is no refusal",
			args: errors.Join(wrap(errRule), pairing),
			want: []*fielderr.Error{pairing},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, fielderr.Leaves(tt.args), cmpopts.EquateErrors()); diff != "" {
				t.Errorf("Leaves (-want +got):\n%s", diff)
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

func TestWithinAddsTheKindToEveryFieldRefusalAndKeepsItsOwn(t *testing.T) {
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
	leaves := fielderr.Leaves(err)
	marks := [][]bool{
		{errors.Is(leaves[0].Kind, errOuter), errors.Is(leaves[0].Kind, errKind), errors.Is(leaves[0], fielderr.ErrConfig)},
		{errors.Is(leaves[1].Kind, errOuter), errors.Is(leaves[1].Kind, errKind), errors.Is(leaves[1], fielderr.ErrConfig)},
	}
	wantMarks := [][]bool{
		{true, true, true},
		{true, false, true},
	}
	difftest.Assert(t, "outer kind, own kind and config mark of each refusal", wantMarks, marks)
	if diff := cmp.Diff("wrapped: owner.Tombstone: rule broken", fielderr.Nodes(err)[1].Error()); diff != "" {
		t.Errorf("wrapper text (-want +got):\n%s", diff)
	}
	if errors.Is(pairing, errOuter) || errors.Is(tombstone, errOuter) {
		t.Errorf("Within changed the caller's errors: %v, %v", pairing.Kind, tombstone.Kind)
	}
	if got := fielderr.Within(nil, errOuter); got != nil {
		t.Errorf("Within(nil) = %v, want nil", got)
	}
}

func TestWithinKeepsEveryWrapperAroundTheKindedRefusal(t *testing.T) {
	errOuter := errors.New("invalid outer options")
	errMark := errors.New("wrapper mark")
	plain := errors.New("stream lookup failed")
	tombstone := &fielderr.Error{
		Field: fieldTombstone,
		Err:   errRule,
	}
	pairing := &fielderr.Error{
		Field: fieldPairing,
		Err:   errRule,
	}
	type want struct {
		Texts  []string
		Marked []bool
		Kinded []bool
	}
	tests := []struct {
		name string
		args error
		want want
	}{
		{
			name: "a fmt.Errorf wrapper keeps its text",
			args: fmt.Errorf("context: %w", tombstone),
			want: want{
				Texts:  []string{"context: owner.Tombstone: rule broken"},
				Marked: []bool{false},
				Kinded: []bool{true},
			},
		},
		{
			name: "a marked wrapper keeps its mark and its text",
			args: mark(tombstone, errMark),
			want: want{
				Texts:  []string{"marked: owner.Tombstone: rule broken"},
				Marked: []bool{true},
				Kinded: []bool{true},
			},
		},
		{
			name: "a join keeps every branch",
			args: errors.Join(wrap(tombstone), plain, mark(pairing, errMark)),
			want: want{
				Texts: []string{
					"wrapped: owner.Tombstone: rule broken",
					"stream lookup failed",
					"marked: owner.Pairing: rule broken",
				},
				Marked: []bool{false, false, true},
				Kinded: []bool{true, false, true},
			},
		},
		{
			name: "a second Within keeps the first kind and the wrapper",
			args: fielderr.Within(wrap(tombstone), errKind),
			want: want{
				Texts:  []string{"wrapped: owner.Tombstone: rule broken"},
				Marked: []bool{false},
				Kinded: []bool{true},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nodes := fielderr.Nodes(fielderr.Within(tt.args, errOuter))

			got := want{}
			for _, node := range nodes {
				got.Texts = append(got.Texts, node.Error())
				got.Marked = append(got.Marked, errors.Is(node, errMark))
				got.Kinded = append(got.Kinded, errors.Is(node, errOuter))
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("nodes (-want +got):\n%s", diff)
			}
		})
	}
}

func TestWithinLeavesAnErrorThatIsNoFieldRefusalAsItIs(t *testing.T) {
	errOuter := errors.New("invalid outer options")
	plain := errors.New("stream lookup failed")
	unmarked := &fielderr.UnmarkedError{
		Field: fieldTombstone,
		Err:   errRule,
	}
	tests := []struct {
		name string
		args error
	}{
		{
			name: "a plain error",
			args: plain,
		},
		{
			name: "an unmarked error under a field name",
			args: unmarked,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := fielderr.Within(tt.args, errOuter)

			difftest.Assert(t, "the same error, no kind, no config mark", []any{true, false, false}, []any{
				errors.Is(err, tt.args) && err.Error() == tt.args.Error(),
				errors.Is(err, errOuter),
				errors.Is(err, fielderr.ErrConfig),
			})
		})
	}
}

func TestAReportPrintsOneLinePerFieldAndSkipsARefusalWhoseInputsAlreadyFailed(t *testing.T) {
	failedPairing := &fielderr.Error{
		Field: fieldPairing,
		Err:   errRule,
	}
	tests := []struct {
		name string
		args error
		want []string
	}{
		{
			name: "a second refusal of the same field",
			args: errors.Join(failedPairing, &fielderr.Error{
				Field: fieldPairing,
				Err:   errKind,
			}),
			want: []string{"renamed.Pairing: rule broken"},
		},
		{
			name: "a refusal bound to a field that failed",
			args: errors.Join(failedPairing, &fielderr.Error{
				Field: fieldTombstone,
				Err:   errRule,
				Bound: fielderr.Bound{
					Field: fieldPairing,
				},
			}),
			want: []string{"renamed.Pairing: rule broken"},
		},
		{
			name: "a refusal derived from a field that failed",
			args: errors.Join(failedPairing, &fielderr.Error{
				Field:  fieldTombstone,
				Err:    errRule,
				Inputs: []fielderr.Name{fieldCAFile, fieldPairing},
			}),
			want: []string{"renamed.Pairing: rule broken"},
		},
		{
			name: "a refusal that suggests setting a field that failed",
			args: errors.Join(failedPairing, &fielderr.Error{
				Field:      fieldTombstone,
				Err:        errRule,
				SetInstead: []fielderr.Name{fieldCAFile, fieldPairing},
			}),
			want: []string{"renamed.Pairing: rule broken"},
		},
		{
			name: "an unmarked error under a field name counts as its failure",
			args: errors.Join(&fielderr.UnmarkedError{
				Field: fieldPairing,
				Err:   errRule,
			}, &fielderr.Error{
				Field: fieldPairing,
				Err:   errKind,
			}),
			want: []string{"renamed.Pairing: rule broken"},
		},
		{
			name: "refusals of fields that did not fail",
			args: errors.Join(failedPairing, &fielderr.Error{
				Field: fieldTombstone,
				Err:   errRule,
				Bound: fielderr.Bound{
					Field: fieldCAFile,
				},
				SetInstead: []fielderr.Name{fieldCertFile},
				Inputs:     []fielderr.Name{fieldCertFile},
			}, errRule, errKind),
			want: []string{
				"renamed.Pairing: rule broken",
				"renamed.Tombstone: rule broken renamed.CAFile set renamed.CertFile",
				"rule broken",
				"invalid owner",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			report := fielderr.NewReport(renamed)

			report.Add(tt.args)

			got := make([]string, 0, len(report.Refusals))
			for _, refusal := range report.Refusals {
				got = append(got, refusal.Error())
			}
			difftest.Assert(t, "printed lines", tt.want, got)
			independent := strings.ReplaceAll(fielderr.Independent(tt.args).Error(), "owner.", "renamed.")
			difftest.Assert(t, "independent lines", tt.want, strings.Split(independent, "\n"))
		})
	}
}

func TestAReportLineKeepsTheMarksOfItsNode(t *testing.T) {
	marked := &fielderr.Error{
		Field: fieldPairing,
		Err:   errRule,
	}
	unmarked := &fielderr.UnmarkedError{
		Field: fieldTombstone,
		Err:   errKind,
	}
	report := fielderr.NewReport(renamed)

	report.Add(errors.Join(marked, unmarked, errRule))

	marks := make([]bool, 0, len(report.Refusals))
	for _, refusal := range report.Refusals {
		marks = append(marks, errors.Is(refusal, fielderr.ErrConfig))
	}
	difftest.Assert(t, "config marks", []bool{true, false, false}, marks)
	failed := map[fielderr.Name]bool{
		"renamed.Pairing":   true,
		"renamed.Tombstone": true,
	}
	difftest.Assert(t, "failed fields", failed, report.Failed)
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

func mark(err, mark error) error {
	return &marked{
		err:  err,
		mark: mark,
	}
}

type marked struct {
	err  error
	mark error
}

func (m *marked) Error() string {
	return "marked: " + m.err.Error()
}

func (m *marked) Unwrap() error {
	return m.err
}

func (m *marked) Is(target error) bool {
	return target == m.mark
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
