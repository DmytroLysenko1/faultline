package provision

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/retry"
)

const (
	eventRoomUnproven = "provision.room_unproven"
	lateReport        = 2 * time.Second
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
	create func(ctx context.Context) error
}

func provisionInRoom(ctx context.Context, conn *natsjs.Conn, config *Config) error {
	js, err := conn.ControlJetStream()
	if err != nil {
		return err
	}
	space := newRoom(js, config, func(ctx context.Context) error {
		return provisionStreamsAndBuckets(ctx, conn, config)
	})
	return space.provision(ctx)
}

func newRoom(js jetstream.JetStream, config *Config, create func(ctx context.Context) error) *room {
	return &room{
		js: js,
		trial: roomTrial{
			js:       js,
			replicas: config.Topology.Replicas,
		},
		config: config,
		create: create,
	}
}

func (r *room) provision(ctx context.Context) error {
	refusal := r.round(ctx)
	if !errors.Is(refusal, errNoRoom) {
		return refusal
	}
	if err := waitForReports(ctx, refusal); err != nil {
		return err
	}
	return r.round(ctx)
}

func waitForReports(ctx context.Context, refusal error) error {
	if !everyServerFull(refusal) {
		return nil
	}
	return stopped(retry.Sleep(ctx, lateReport))
}

func (r *room) round(ctx context.Context) error {
	wanted, err := r.demand(ctx)
	if err != nil {
		return err
	}
	err = r.fill(ctx, &wanted)
	if storageRefused(err) {
		return fmt.Errorf("%w: %s; NATS has less and does not say how much: %w", errNoRoom, &wanted, err)
	}
	return err
}

func (r *room) fill(ctx context.Context, wanted *demand) error {
	if err := r.prove(ctx, wanted); err != nil {
		return err
	}
	return r.create(ctx)
}

func (r *room) prove(ctx context.Context, wanted *demand) error {
	if !wanted.creates || wanted.missing <= 0 {
		return nil
	}
	answer := r.trial.run(ctx, wanted.missing)
	if !answer.Unproven {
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
	streams := config.Topology.StreamConfigs()
	for partition := range config.Topology.Partitions {
		options := partitionCheckpoint(config.Checkpoint, uint16(partition))
		streams = append(streams, jetstream.StreamConfig{
			Name:     options.ObjectStream(),
			MaxBytes: options.MaxBytes,
		})
	}
	return streams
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
	d.missing -= info.Config.MaxBytes
	return nil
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
