package routerules_test

import (
	"errors"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.yaml.in/yaml/v3"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/routerules"
)

const valid = `version: 1
services:
  - namespace: shop
    name: catalog
    routes:
      - /products/{sku}/reviews
      - /v1/{tenant}/items/{id}
`

func TestParseBuildsRulesThatTheNormalizerApplies(t *testing.T) {
	rules, err := routerules.Parse([]byte(valid))
	if err != nil {
		t.Fatal(err)
	}
	catalog := resource.ServiceRef{Namespace: "shop", Name: "catalog"}

	got := operation.NewNormalizer(rules).Normalize(catalog, &operation.Facts{HTTPMethod: "GET",
		Path: "/products/ABC/reviews"})

	want := operation.Operation{Protocol: operation.ProtocolHTTP, Name: "GET /products/{sku}/reviews"}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("operation mismatch (-want +got):\n%s", diff)
	}
}

func TestParseRejectsInvalidFiles(t *testing.T) {
	twoServices := "version: 1\nservices:\n  - name: a\n    routes: [/a]\n  - name: b\n    routes:\n      - /ok\n" +
		"      - /b//c\n"
	type want struct {
		Line       int
		RuleReason string
	}
	tests := []struct {
		name    string
		args    string
		want    want
		wantErr error
	}{
		{name: "route with an empty segment", args: valid + "      - /a//b\n",
			want: want{Line: 8, RuleReason: "has an empty segment"}, wantErr: operation.ErrInvalidRules},
		{name: "route in the second service", args: twoServices,
			want: want{Line: 8, RuleReason: "has an empty segment"}, wantErr: operation.ErrInvalidRules},
		{name: "service without a name", args: "version: 1\nservices:\n  - namespace: shop\n    routes: [/a]\n",
			want: want{
				Line: 3,
			}, wantErr: resource.ErrInvalid},
		{
			name: "a service name no trace can have",
			args: valid + "  - name: \"cart\\n\"\n    routes: [/a]\n",
			want: want{
				Line: 8,
			},
			wantErr: resource.ErrInvalid,
		},
		{name: "service repeated through an alias",
			args: "version: 1\nservices:\n  - &a {name: a, routes: [/x]}\n  - *a\n",
			want: want{Line: 4, RuleReason: "service is listed twice"}, wantErr: operation.ErrInvalidRules},
		{name: "unknown field", args: "version: 1\nservices:\n  - name: a\n    paths: [/x]\n",
			wantErr: operation.ErrInvalidRules},
		{name: "unsupported version", args: "services: []\nversion: 2\n", want: want{Line: 2},
			wantErr: operation.ErrInvalidRules},
		{
			name:    "no version",
			args:    "services: []\n",
			wantErr: operation.ErrInvalidRules,
		},
		{name: "two documents", args: "version: 1\n---\nversion: 1\n", wantErr: operation.ErrInvalidRules},
		{name: "empty file", args: "", wantErr: operation.ErrInvalidRules},
		{name: "file over 1 MiB", args: "version: 1\n#" + strings.Repeat("x", routerules.MaxFileBytes),
			wantErr: operation.ErrInvalidRules},
		{name: "wrong type", args: "version: one\n", wantErr: operation.ErrInvalidRules},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := routerules.Parse([]byte(tt.args))
			if !errors.Is(err, tt.wantErr) || !errors.Is(err, operation.ErrInvalidRules) {
				t.Fatalf("Parse() = %v, want %v and ErrInvalidRules", err, tt.wantErr)
			}
			var got want
			if lineErr, ok := errors.AsType[*routerules.LineError](err); ok {
				got.Line = lineErr.Line
			}
			if ruleErr, ok := errors.AsType[*operation.RuleError](err); ok {
				got.RuleReason = ruleErr.Reason
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("error details mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestARuleErrorNamesKeysThatTheFileHas(t *testing.T) {
	tests := []struct {
		name string
		args string
		want any
	}{
		{
			name: "the name of a service",
			args: valid + "  - name: \"cart\\n\"\n    routes: [/a]\n",
			want: "cart\n",
		},
		{
			name: "the namespace of a service",
			args: valid + "  - name: cart\n    namespace: \"shop\\n\"\n    routes: [/a]\n",
			want: "shop\n",
		},
		{
			name: "a route",
			args: valid + "  - name: cart\n    routes: [/a, /b//c]\n",
			want: "/b//c",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := routerules.Parse([]byte(tt.args))
			if !errors.Is(err, operation.ErrInvalidRules) {
				t.Fatalf("Parse() = %v, want %v", err, operation.ErrInvalidRules)
			}
			if diff := cmp.Diff(tt.want, valueNamedBy(t, err.Error(), tt.args)); diff != "" {
				t.Errorf("value of the file that %q names (-want +got):\n%s", err, diff)
			}
		})
	}
}

func valueNamedBy(t *testing.T, message, file string) any {
	t.Helper()
	var value any
	if err := yaml.Unmarshal([]byte(file), &value); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	keys := regexp.MustCompile(`(\w+)\[(\d+)\]|(\w+): control character`)
	for _, key := range keys.FindAllStringSubmatch(message, -1) {
		value = entryOf(t, value, key[1]+key[3])
		if key[2] != "" {
			value = itemOf(t, value, key[2])
		}
	}
	return value
}

func entryOf(t *testing.T, value any, key string) any {
	t.Helper()
	mapping, _ := value.(map[string]any)
	entry, present := mapping[key]
	if !present {
		t.Fatalf("the message names the key %q, the file has only %v there", key, value)
	}
	return entry
}

func itemOf(t *testing.T, value any, number string) any {
	t.Helper()
	list, _ := value.([]any)
	index, err := strconv.Atoi(number)
	if err != nil || index >= len(list) {
		t.Fatalf("the message names item %s, the file has only %v there", number, value)
	}
	return list[index]
}

func FuzzParse(f *testing.F) {
	f.Add([]byte(valid))
	f.Add([]byte("version: 1\nservices:\n  - name: a\n    routes:\n      - /a/{b}\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		rules, err := routerules.Parse(data)
		if err != nil && !errors.Is(err, operation.ErrInvalidRules) {
			t.Fatalf("Parse() = %v, want ErrInvalidRules", err)
		}
		if err == nil && rules == nil {
			t.Fatal("Parse() returned neither rules nor an error")
		}
	})
}

func TestLineErrorWithoutALineKeepsTheCause(t *testing.T) {
	cause := &operation.RuleError{
		Service: 0,
		Route:   -1,
		Reason:  "service is listed twice",
	}

	got := (&routerules.LineError{Err: cause}).Error()

	if diff := cmp.Diff(cause.Error(), got); diff != "" {
		t.Errorf("message of an error with an unknown line (-want +got):\n%s", diff)
	}
}

func TestADecodeFailureIsOneLine(t *testing.T) {
	tests := []struct {
		name string
		args string
		want string
	}{
		{
			name: "a file that is not a rules document",
			args: "this is not a rules file",
			want: "invalid route rules: yaml: unmarshal errors: line 1: cannot unmarshal !!str `this is...` " +
				"into routerules.document",
		},
		{
			name: "two fields of the wrong type",
			args: "version: one\nservices: two\n",
			want: "invalid route rules: yaml: unmarshal errors: line 1: cannot unmarshal !!str `one` into int " +
				"line 2: cannot unmarshal !!str `two` into []routerules.service",
		},
		{
			name: "a second document",
			args: "version: 1\n---\nversion: 1\n",
			want: "invalid route rules: more than one YAML document or trailing content",
		},
		{
			name: "trailing content that does not parse",
			args: "version: 1\n---\n[\n",
			want: "invalid route rules: more than one YAML document or trailing content: " +
				"yaml: line 3: did not find expected node content",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := routerules.Parse([]byte(tt.args))
			if !errors.Is(err, operation.ErrInvalidRules) {
				t.Fatalf("Parse() = %v, want %v", err, operation.ErrInvalidRules)
			}
			if diff := cmp.Diff(tt.want, err.Error()); diff != "" {
				t.Errorf("message (-want +got):\n%s", diff)
			}
		})
	}
}
