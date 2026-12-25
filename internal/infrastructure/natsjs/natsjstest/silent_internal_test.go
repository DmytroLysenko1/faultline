package natsjstest

import (
	"testing"
	"testing/synctest"

	"github.com/nats-io/nats.go"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const unansweredSubject = "unanswered"

func TestASilentServerTakesTheLargestPayloadItAdvertisesWithoutAnAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := ConnectSilent(t).NATS

		err := client.Publish(unansweredSubject, make([]byte, client.MaxPayload()))

		if err != nil {
			t.Errorf("Publish = %v, want the payload taken", err)
		}
		synctest.Wait()
		difftest.Assert(t, "status after the largest payload", nats.CONNECTED, client.Status())
	})
}
