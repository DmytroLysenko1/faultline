package reference_test

import (
	"compress/gzip"
	"errors"
	"io"
	"io/fs"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
	"github.com/DmytroLysenko1/faultline/test/demo/reference"
)

const exportOfOneSpan = `{"resourceSpans":[{"scopeSpans":[{"spans":[{"name":"one"}]}]}]}`

func TestARecordingIsReadWholeOrRefused(t *testing.T) {
	two := otlptest.Gzip(t, []byte(exportOfOneSpan+"\n"+exportOfOneSpan+"\n"))
	tests := []struct {
		name    string
		content []byte
		want    []int
		wantErr error
	}{
		{
			name:    "one export on each line",
			content: two,
			want:    []int{1, 1},
		},
		{
			name:    "an export without spans",
			content: otlptest.Gzip(t, []byte("{}")),
			want:    []int{0},
		},
		{
			name:    "nothing recorded",
			content: otlptest.Gzip(t, nil),
		},
		{
			name:    "not zipped",
			content: []byte(exportOfOneSpan),
			wantErr: gzip.ErrHeader,
		},
		{
			name:    "cut in the middle",
			content: two[:len(two)-12],
			wantErr: io.ErrUnexpectedEOF,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			exports, err := reference.Recording(filetest.Write(t, "recorded.json.gz", tt.content))
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
			var got []int
			for _, export := range exports {
				got = append(got, export.SpanCount())
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("spans of the exports (-want +got):\n%s", diff)
			}
		})
	}
	if _, err := reference.Recording("no-such-file"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a missing recording: err = %v, want %v", err, fs.ErrNotExist)
	}
}

func TestABrokenRecordingNamesTheExport(t *testing.T) {
	path := filetest.Write(t, "recorded.json.gz", otlptest.Gzip(t, []byte("{}\n{}\n]")))
	if _, err := reference.Recording(path); err == nil || !strings.HasPrefix(err.Error(), "export 3: ") {
		t.Errorf("err = %v, want one that begins with export 3", err)
	}
}
