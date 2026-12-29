package provision

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
)

const (
	eventRoomUnproven = "provision.room_unproven"
	roomRounds        = 2
	listBreak         = ", "
	settingBreak      = " or "
	hintRaiseStore    = "raise max_file_store of every NATS server (or the storage limit of the account, if it has one)"
	hintCheckStore    = "check that max_file_store of every NATS server covers the need"
)

var errNoRoom = errors.New("NATS has no room for the streams")

type demand struct {
	limited []jetstream.StreamConfig
	need    int64
	missing int64
	creates bool
}

type room struct {
	js     jetstream.JetStream
	trial  roomTrial
	config *Config
}

func provisionInRoom(ctx context.Context, conn *natsjs.Conn, config *Config) error {
	js, err := conn.ControlJetStream()
	if err != nil {
		return err
	}
	space := room{
		js: js,
		trial: roomTrial{
			js:       js,
			replicas: config.Topology.Replicas,
		},
		config: config,
	}
	return space.provision(ctx, conn)
}

func (r *room) provision(ctx context.Context, conn *natsjs.Conn) error {
	var wanted demand
	var err error
	for range roomRounds {
		wanted, err = r.round(ctx, conn)
		if !takenSinceProven(err) {
			return err
		}
	}
	return wanted.refusal(err)
}

func takenSinceProven(err error) bool {
	return storageRefused(err) && !errors.Is(err, errNoRoom)
}

func (r *room) round(ctx context.Context, conn *natsjs.Conn) (demand, error) {
	wanted, err := r.prove(ctx)
	if err != nil {
		return wanted, err
	}
	return wanted, provisionStreamsAndBuckets(ctx, conn, r.config)
}

func (r *room) prove(ctx context.Context) (demand, error) {
	wanted, err := r.demand(ctx)
	for err == nil && wanted.unproven() {
		answer := r.trial.run(ctx, wanted.missing)
		if answer.Verdict != roomMissing {
			err = r.settle(ctx, &wanted, answer)
			return wanted, err
		}
		wanted, err = r.smaller(ctx, &wanted, answer.Cause)
	}
	return wanted, err
}

func (r *room) smaller(ctx context.Context, before *demand, cause error) (demand, error) {
	now, err := r.demand(ctx)
	if err == nil && now.missing >= before.missing {
		err = now.refusal(cause)
	}
	return now, err
}

func (r *room) settle(ctx context.Context, wanted *demand, answer roomAnswer) error {
	if answer.Verdict != roomUnproven {
		return answer.Cause
	}
	r.config.Logger.LogAttrs(ctx, slog.LevelWarn, eventRoomUnproven,
		slog.String("need", wanted.String()),
		slog.String("error", answer.Cause.Error()),
		slog.String("hint", hintCheckStore),
	)
	return nil
}

func (r *room) demand(ctx context.Context) (demand, error) {
	wanted := demand{
		limited: limitedStreams(r.config),
	}
	for i := range wanted.limited {
		if err := wanted.add(ctx, r.js, &wanted.limited[i]); err != nil {
			return demand{}, err
		}
	}
	return wanted, nil
}

func limitedStreams(config *Config) []jetstream.StreamConfig {
	configs := config.Topology.StreamConfigs()
	for partition := range config.Topology.Partitions {
		configs = append(configs, partitionCheckpoint(config.Checkpoint, uint16(partition)).StreamConfigs()...)
	}
	return slices.DeleteFunc(configs, func(stream jetstream.StreamConfig) bool {
		return stream.MaxBytes <= 0
	})
}

func (d *demand) add(ctx context.Context, js jetstream.JetStream, stream *jetstream.StreamConfig) error {
	d.need += stream.MaxBytes
	d.missing += stream.MaxBytes
	info, err := natsjs.StreamInfo(ctx, js, stream.Name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		d.creates = true
		return nil
	}
	if err != nil {
		return err
	}
	d.missing -= max(info.Config.MaxBytes, 0)
	return nil
}

func (d *demand) unproven() bool {
	return d.creates && d.missing > 0
}

func (d *demand) refusal(cause error) error {
	return fmt.Errorf("%w: %s; NATS has less and does not say how much: %w", errNoRoom, d, cause)
}

func (d *demand) String() string {
	parts := make([]string, 0, len(d.limited))
	for i := range d.limited {
		parts = append(parts, d.limited[i].Name+" "+membudget.InMiB(d.limited[i].MaxBytes))
	}
	return fmt.Sprintf("%s needed on each server (%s), %s of it not reserved yet",
		membudget.InMiB(d.need), strings.Join(parts, listBreak), membudget.InMiB(max(d.missing, 0)))
}

func withoutRoom(seen *rolestack.Observed) bool {
	return errors.Is(seen.Err, errNoRoom)
}

func withoutRoomOutcome(sizeEnvs []string) func(*rolestack.Observed) rolestack.Outcome {
	return func(*rolestack.Observed) rolestack.Outcome {
		return rolestack.Outcome{
			Code: rolestack.ExitConfig,
			Hint: "lower " + strings.Join(sizeEnvs, settingBreak) + listBreak + "or " + hintRaiseStore,
		}
	}
}
