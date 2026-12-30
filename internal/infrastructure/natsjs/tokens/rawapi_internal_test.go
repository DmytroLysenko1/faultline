package tokens

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

func causedBy[T error](err error) bool {
	_, found := errors.AsType[T](err)
	return found
}

func TestAMalformedAnswerNamesItsCauseAndNoValueOfTheGrant(t *testing.T) {
	l := startLossy(t)
	grant := testGrant(t, 41)
	value, err := encodeEntry(&grant)
	if err != nil {
		t.Fatalf("encodeEntry: %v", err)
	}
	data := base64.StdEncoding.EncodeToString(value)
	tests := []struct {
		name string
		args string
		want func(err error) bool
	}{
		{
			name: "an answer that is no JSON",
			args: fmt.Sprintf(`{"message":{"subject":%q,"seq":1,"data":%q]`, keyOf(grant.ID), data),
			want: causedBy[*json.SyntaxError],
		},
		{
			name: "data that is no base64",
			args: fmt.Sprintf(`{"message":{"subject":%q,"seq":1,"data":%q}}`, keyOf(grant.ID), data+"!"),
			want: causedBy[base64.CorruptInputError],
		},
		{
			name: "a string in place of the sequence",
			args: fmt.Sprintf(`{"message":{"subject":%q,"seq":%q}}`, keyOf(grant.ID), data),
			want: causedBy[*json.UnmarshalTypeError],
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l.proxy.Intercept(once(natsjstest.StreamMsgGetAPIPrefix, func() natsjstest.Verdict {
				return natsjstest.Answer([]byte(tt.args))
			}))

			_, found, err := leaderGet(t.Context(), l.conn.Control.NATS, natsjs.LocalAPIPrefix, StreamName, keyOf(grant.ID))

			difftest.Assert(t, "found, malformed, the cause, a value of the grant in the text", []any{false, true, true, false}, []any{
				found,
				errors.Is(err, errMalformedAnswer),
				tt.want(err),
				strings.Contains(difftest.ErrText(err), data),
			})
		})
	}
}
