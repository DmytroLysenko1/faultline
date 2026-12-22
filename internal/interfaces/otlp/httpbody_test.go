package otlp

import (
	"errors"
	"net/http"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	tracesURL      = "http://otlp/v1/traces"
	statusAccepted = http.StatusOK
)

func testOptions() Options {
	return DefaultOptions(logtest.Logger(&logtest.Buffer{}), clocktest.NewManual(time.Unix(0, 0)))
}

var errClientGone = errors.New("client went away")
