package admission_test

import "testing"

func BenchmarkReasonName(b *testing.B) {
	labels := prepared(b)
	total := 0
	for b.Loop() {
		total += len(labels)
	}
	if total == 0 {
		b.Fatal("no labels")
	}
}
