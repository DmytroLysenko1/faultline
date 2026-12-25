package natsjstest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	streamWrongLastSequence jetstream.ErrorCode = 10071
	streamSubjectInProcess  jetstream.ErrorCode = 10164
)

const (
	pingEveryServer     = "$SYS.REQ.ACCOUNT.PING.STATZ"
	answerWithoutClient = `{"include_unused":true}`
)

const (
	SettleWithin = 30 * time.Second
	askWithin    = 2 * time.Second
	askEvery     = 50 * time.Millisecond
)

var (
	errNoStreamLeader = errors.New("stream has no leader yet")
	errUnnamedServer  = errors.New("an answer names no server")
	errProbeStored    = errors.New("the stream stored a probe it had to refuse")
)

func Eventually(tb testing.TB, what string, ready func(ctx context.Context) error) {
	tb.Helper()
	waittest.SettleEvery(tb, what, SettleWithin, askEvery, func() error {
		return ask(tb, ready)
	})
}

func ask(tb testing.TB, ready func(ctx context.Context) error) error {
	ctx, cancel := context.WithTimeout(tb.Context(), askWithin)
	defer cancel()
	return ready(ctx)
}

func AwaitStreamLeader(tb testing.TB, js jetstream.JetStream, name string) {
	tb.Helper()
	Eventually(tb, "a leader of stream "+name, func(ctx context.Context) error {
		stream, err := js.Stream(ctx, name)
		if err != nil {
			return err
		}
		if cluster := stream.CachedInfo().Cluster; cluster != nil && cluster.Leader == "" {
			return errNoStreamLeader
		}
		return nil
	})
}

func AwaitStreamServes(tb testing.TB, js jetstream.JetStream, subjects ...string) {
	tb.Helper()
	for _, subject := range subjects {
		Eventually(tb, "a stream answering on "+subject, func(ctx context.Context) error {
			_, err := js.Publish(ctx, subject, nil, jetstream.WithExpectLastSequence(math.MaxUint64))
			return refusedByTheStream(err)
		})
	}
}

func refusedByTheStream(err error) error {
	if err == nil {
		return errProbeStored
	}
	if refusedWith(err, streamWrongLastSequence) {
		return nil
	}
	return err
}

func WhileSubjectInProcess(ctx context.Context, write func() error) error {
	for {
		err := write()
		if !refusedWith(err, streamSubjectInProcess) {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(askEvery):
		}
	}
}

func refusedWith(err error, code jetstream.ErrorCode) bool {
	refusal, ok := errors.AsType[*jetstream.APIError](err)
	return ok && refusal.ErrorCode == code
}

func (c *Cluster) inspectWith(options *server.Options) {
	c.tb.Helper()
	admitted, err := admitInspector(c.tb, options)
	if err != nil {
		c.tb.Fatalf("nats server %s: %v", options.ServerName, err)
	}
	c.inspectors = append(c.inspectors, admitted)
}

func (c *Cluster) awaitEveryAnswer() {
	c.tb.Helper()
	for node, admitted := range c.inspectors {
		if admitted.leftOut {
			continue
		}
		Eventually(c.tb, fmt.Sprintf("an answer from every nats server to server %d", node), func(ctx context.Context) error {
			return c.answeredOver(ctx, node)
		})
	}
}

func (c *Cluster) answeredOver(ctx context.Context, node int) error {
	inProcess := []nats.Option{
		nats.InProcessServer(c.Servers[node]),
		nats.NoReconnect(),
	}
	nc, err := nats.Connect("", slices.Concat(c.inspectors[node].login, inProcess)...)
	if err != nil {
		return fmt.Errorf("log in to nats server %d: %w", node, err)
	}
	defer nc.Close()
	return answeredBy(ctx, nc, c.running())
}

func answeredBy(ctx context.Context, nc *nats.Conn, servers int) error {
	inbox := nc.NewInbox()
	answers, err := nc.SubscribeSync(inbox)
	if err != nil {
		return fmt.Errorf("subscribe to the answers: %w", err)
	}
	if err := nc.PublishRequest(pingEveryServer, inbox, []byte(answerWithoutClient)); err != nil {
		return errors.Join(err, answers.Unsubscribe())
	}
	return errors.Join(collectAnswers(ctx, answers, servers), answers.Unsubscribe())
}

func collectAnswers(ctx context.Context, answers *nats.Subscription, servers int) error {
	answered := make(map[string]struct{}, servers)
	for len(answered) < servers {
		answer, err := answers.NextMsgWithContext(ctx)
		if err != nil {
			return fmt.Errorf("%d of %d servers answered: %w", len(answered), servers, err)
		}
		name, err := answeringServer(answer.Data)
		if err != nil {
			return err
		}
		answered[name] = struct{}{}
	}
	return nil
}

func answeringServer(data []byte) (string, error) {
	var answer struct {
		Server struct {
			Name string `json:"name"`
		} `json:"server"`
	}
	if err := json.Unmarshal(data, &answer); err != nil {
		return "", fmt.Errorf("decode %s: %w", pingEveryServer, err)
	}
	if answer.Server.Name == "" {
		return "", errUnnamedServer
	}
	return answer.Server.Name, nil
}
