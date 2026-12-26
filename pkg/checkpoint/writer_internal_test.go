package checkpoint

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/writetest"
)

const (
	pairSection       = Tag(1)
	pairVersion       = 1
	randomPairs       = 200_000
	pairsAfterFailure = 100_000
	headerWrites      = 1
)

var errPairDisk = errors.New("disk full")

type pairWrite func(w *Writer, first, second uint64)

func onePair(w *Writer, first, second uint64) {
	w.Pair(first, second)
}

func twoNumbers(w *Writer, first, second uint64) {
	w.Uint(first)
	w.Uint(second)
}

func filledWriter(out io.Writer, payload int) *Writer {
	w := NewWriter(out, pairVersion)
	w.Begin(pairSection)
	w.chunk = append(w.chunk, make([]byte, payload)...)
	return w
}

func afterPayload(payload int, write pairWrite, first, second uint64) []byte {
	var out bytes.Buffer
	w := filledWriter(&out, payload)
	write(w, first, second)
	w.Bool(true)
	w.End()
	return out.Bytes()
}

func valuesOfEveryLength() []uint64 {
	values := []uint64{0}
	for length := 1; length < maxVarintBytes; length++ {
		values = append(values, uint64(1)<<(7*length)-1, uint64(1)<<(7*length))
	}
	return append(values, math.MaxUint64)
}

func chunkLengths(data []byte) []int {
	var lengths []int
	for rest := data[len(magic)+versionBytes:]; len(rest) > 0; {
		length := int(binary.LittleEndian.Uint32(rest[tagBytes:]))
		lengths = append(lengths, length)
		rest = rest[frameBytes+length+crcBytes:]
	}
	return lengths
}

func TestAPairHasTheBytesOfTwoNumbersAroundTheEndOfAChunk(t *testing.T) {
	for payload := flushAtBytes - 2*maxVarintBytes - 1; payload <= flushAtBytes; payload++ {
		t.Run(fmt.Sprintf("%d bytes before the end", flushAtBytes-payload), func(t *testing.T) {
			for _, first := range valuesOfEveryLength() {
				for _, second := range valuesOfEveryLength() {
					want := afterPayload(payload, twoNumbers, first, second)
					if !bytes.Equal(want, afterPayload(payload, onePair, first, second)) {
						t.Errorf("Pair(%d, %d) writes other bytes than two numbers", first, second)
					}
				}
			}
		})
	}
}

func TestAPairIsCutBetweenItsNumbersWhenTheFirstFillsTheChunk(t *testing.T) {
	tests := []struct {
		name    string
		payload int
		first   uint64
		second  uint64
		want    []int
	}{
		{
			name:    "the pair ends exactly at the end",
			payload: 61_418,
			first:   1,
			second:  2,
			want:    []int{61_420, 1, 0},
		},
		{
			name:    "only the first number fits",
			payload: 61_419,
			first:   1,
			second:  2,
			want:    []int{61_420, 2, 0},
		},
		{
			name:    "no number fits",
			payload: 61_420,
			first:   1,
			second:  2,
			want:    []int{61_420, 3, 0},
		},
		{
			name:    "the largest numbers fit",
			payload: 61_409,
			first:   math.MaxUint64,
			second:  math.MaxUint64,
			want:    []int{61_429, 1, 0},
		},
		{
			name:    "the largest first number fills the chunk",
			payload: 61_410,
			first:   math.MaxUint64,
			second:  math.MaxUint64,
			want:    []int{61_420, 11, 0},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := chunkLengths(afterPayload(tt.payload, onePair, tt.first, tt.second))

			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("chunk lengths mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestManyRandomPairsHaveTheBytesOfTheirNumbers(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261227, 1))
	var pairs, numbers bytes.Buffer
	onePairs, twoUints := filledWriter(&pairs, 0), filledWriter(&numbers, 0)
	for range randomPairs {
		first, second := rng.Uint64()>>rng.IntN(64), rng.Uint64()>>rng.IntN(64)
		onePair(onePairs, first, second)
		twoNumbers(twoUints, first, second)
	}
	onePairs.End()
	twoUints.End()

	if err := onePairs.Err(); err != nil {
		t.Fatalf("write: %v", err)
	}
	if !bytes.Equal(numbers.Bytes(), pairs.Bytes()) {
		t.Errorf("%d pairs write other bytes than their numbers", randomPairs)
	}
}

func TestAPairFailsLikeTwoNumbers(t *testing.T) {
	type outcome struct {
		Failure string
		Written []byte
		Pending int
	}
	tests := []struct {
		name    string
		payload int
		writes  int
		before  func(w *Writer)
		wantErr error
	}{
		{
			name:    "outside a section",
			writes:  math.MaxInt,
			before:  (*Writer).End,
			wantErr: errNotInSection,
		},
		{
			name:    "after an earlier failure",
			payload: 3,
			writes:  math.MaxInt,
			before: func(w *Writer) {
				w.Count(-1)
			},
			wantErr: errNegativeCount,
		},
		{
			name:    "after an earlier failure on a full chunk",
			payload: flushAtBytes,
			writes:  math.MaxInt,
			before: func(w *Writer) {
				w.Count(-1)
			},
			wantErr: errNegativeCount,
		},
		{
			name:    "the disk fails before the pair",
			payload: flushAtBytes,
			writes:  headerWrites,
			wantErr: errPairDisk,
		},
		{
			name:    "the disk fails inside the pair",
			payload: flushAtBytes - 1,
			writes:  headerWrites,
			wantErr: errPairDisk,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			run := func(write pairWrite) (outcome, error) {
				var out bytes.Buffer
				w := filledWriter(io.MultiWriter(&out, writetest.FailingAfter(tt.writes, errPairDisk)), tt.payload)
				if tt.before != nil {
					tt.before(w)
				}
				for range pairsAfterFailure {
					write(w, 1, math.MaxUint64)
				}
				return outcome{
					Failure: fmt.Sprint(w.Err()),
					Written: out.Bytes(),
					Pending: w.payloadBytes(),
				}, w.Err()
			}
			want, _ := run(twoNumbers)

			got, err := run(onePair)

			if !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("a pair fails unlike two numbers (-two numbers +pair):\n%s", diff)
			}
		})
	}
}
