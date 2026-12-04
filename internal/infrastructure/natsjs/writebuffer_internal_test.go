package natsjs

import (
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats.go"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
)

const (
	writeBufferChildEnv  = "NATSJS_WRITE_BUFFER_CHILD"
	writeBufferTestRun   = "-test.run=^TestAWriteBufferStaysWithinItsAccountedBytes$"
	writeBufferSlack     = 8 << 10
	writeBufferMeasured  = "write buffer measured"
	writeBufferSubject   = "write.buffer"
	journalMessageBytes  = 6_295_552
	checkpointChunkBytes = 2_101_248
)

func TestAWriteBufferCountsTheFlushLimitTheControlLineAndAQuarterMore(t *testing.T) {
	got := []int64{
		WriteBufferBytes(journalMessageBytes),
		WriteBufferBytes(checkpointChunkBytes),
		WriteBufferBytes(0),
		WriteBufferBytes(1),
	}

	want := []int64{7_915_520, 2_672_640, 46_080, 46_082}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("write buffer bytes (-want +got):\n%s", diff)
	}
}

func TestAWriteBufferStaysWithinItsAccountedBytes(t *testing.T) {
	if url, child := os.LookupEnv(writeBufferChildEnv); child {
		measureWriteBuffer(t, url)
		return
	}
	cluster := natsjstest.Start(t, 1)
	command := exec.CommandContext(t.Context(), os.Args[0], writeBufferTestRun, "-test.v", "-test.count=1")
	command.Env = append(os.Environ(), writeBufferChildEnv+"="+cluster.URLs()[0])

	output, err := command.CombinedOutput()

	if err != nil || !strings.Contains(string(output), writeBufferMeasured) {
		t.Fatalf("child = %v, want a measured write buffer within its accounted bytes:\n%s", err, output)
	}
}

func measureWriteBuffer(t *testing.T, url string) {
	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("child connect %s: %v", url, err)
	}
	t.Cleanup(nc.Close)
	payloads := [][]byte{
		make([]byte, 1<<10),
		make([]byte, 64<<10),
		make([]byte, 1<<20),
		make([]byte, PayloadNeed()),
	}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for _, payload := range payloads {
		if err := nc.Publish(writeBufferSubject, payload); err != nil {
			t.Fatalf("child publish %d B: %v", len(payload), err)
		}
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(payloads)

	grown := int64(after.HeapInuse) - int64(before.HeapInuse)
	bound := WriteBufferBytes(PayloadNeed()) + writeBufferSlack
	if grown > bound {
		t.Fatalf("heap grew %d B over the publishes, want at most %d B", grown, bound)
	}
	t.Logf("%s: %d B of %d B", writeBufferMeasured, grown, bound)
}
