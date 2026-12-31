package lease

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

func TestASuspendedLeaseLogsItsRenewalAgeInSeconds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newFakeStore(productionTTL)
		logs := &logtest.Buffer{}
		options := productionOptions()
		options.Logger = logtest.Logger(logs)
		lease := claimedWith(t, store, options)
		store.failAlways(hang)
		stop, _ := running(t, lease)

		synctest.Sleep(productionLost + 2*time.Second)
		store.failAlways(answer)
		if err := stop(); err != nil {
			t.Fatalf("Run: %v", err)
		}

		line := logs.Event(t, "lease.suspended")
		age, isNumber := line["renew_age_seconds"].(float64)
		if !isNumber || age < productionLost.Seconds() || age >= productionTTL.Seconds() {
			t.Errorf("lease.suspended = %v, want renew_age_seconds from 20 up to 25", line)
		}
	})
}
