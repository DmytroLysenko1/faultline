package tokens

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"

	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

const (
	publishHeaders = 3
	parallelReads  = 8
)

var (
	ErrBucketMissing = errors.New("token bucket missing")
	ErrBucketDrift   = errors.New("token bucket configuration drifted")
	ErrTooManyKeys   = errors.New("token bucket holds more keys than the directory reads")
)

type bucketState struct {
	LastSeq  uint64
	FirstSeq uint64
	Msgs     uint64
	Created  time.Time
}

func (s bucketState) equal(other bucketState) bool {
	return s.LastSeq == other.LastSeq &&
		s.FirstSeq == other.FirstSeq &&
		s.Msgs == other.Msgs &&
		s.Created.Equal(other.Created)
}

type bucketEntries struct {
	State   bucketState
	Grants  credential.Grants
	Invalid []string
}

type readKey func(ctx context.Context, subject string) (credential.Grant, bool, error)

type infoRequest struct {
	SubjectsFilter string `json:"subjects_filter,omitempty"`
}

type infoResponse struct {
	Error *apiError `json:"error"`
	jetstream.StreamInfo
}

type bucketReader struct {
	nc     *nats.Conn
	api    natsjs.APIPrefix
	stream string
}

func (r bucketReader) readState(ctx context.Context) (bucketState, configVerdict, error) {
	info, verdict, err := r.leaderInfo(ctx, "")
	if err != nil {
		return bucketState{}, verdict, err
	}
	return stateOf(info), verdict, nil
}

func (r bucketReader) readEntries(ctx context.Context) (bucketEntries, configVerdict, error) {
	info, verdict, err := r.leaderInfo(ctx, allSubjects)
	if err != nil {
		return bucketEntries{}, verdict, err
	}
	if info.State.NumSubjects > MaxGrants || len(info.State.Subjects) > MaxGrants {
		return bucketEntries{}, verdict, fmt.Errorf("%d keys, limit %d: %w", info.State.NumSubjects, MaxGrants, ErrTooManyKeys)
	}
	entries, err := collectEntries(ctx, slices.Sorted(maps.Keys(info.State.Subjects)), r.readKey)
	if err != nil {
		return bucketEntries{}, verdict, err
	}
	entries.State = stateOf(info)
	return entries, verdict, nil
}

func collectEntries(ctx context.Context, subjects []string, read readKey) (bucketEntries, error) {
	found := newKeyCollector(read)
	readers, readersCtx := errgroup.WithContext(ctx)
	readers.SetLimit(parallelReads)
	for _, subject := range subjects {
		readers.Go(func() error {
			return found.collect(readersCtx, subject)
		})
	}
	if err := readers.Wait(); err != nil {
		return bucketEntries{}, fmt.Errorf("read %d keys: %w", len(subjects), err)
	}
	return found.inOrder(), nil
}

type keyCollector struct {
	read    readKey
	lock    sync.Mutex
	grants  credential.Grants
	invalid []string
}

func newKeyCollector(read readKey) *keyCollector {
	return &keyCollector{
		read:   read,
		grants: credential.Grants{},
	}
}

func (c *keyCollector) collect(ctx context.Context, subject string) error {
	grant, present, err := c.read(ctx, subject)
	if err != nil && !errors.Is(err, errInvalidEntry) {
		return err
	}
	c.add(subject, &grant, present, err)
	return nil
}

func (c *keyCollector) add(subject string, grant *credential.Grant, present bool, err error) {
	c.lock.Lock()
	defer c.lock.Unlock()
	if err != nil {
		c.invalid = append(c.invalid, subject)
		return
	}
	if present {
		c.grants[grant.ID] = *grant
	}
}

func (c *keyCollector) inOrder() bucketEntries {
	slices.Sort(c.invalid)
	for index, subject := range c.invalid {
		c.invalid[index] = entryName(subject)
	}
	return bucketEntries{
		Grants:  c.grants,
		Invalid: c.invalid,
	}
}

func (r bucketReader) readKey(ctx context.Context, subject string) (credential.Grant, bool, error) {
	id, err := idOf(subject)
	if err != nil {
		return credential.Grant{}, false, err
	}
	entry, found, err := r.lookup(ctx, subject)
	if err != nil || !found {
		return credential.Grant{}, false, err
	}
	if !published(entry, id) {
		return credential.Grant{}, false, fmt.Errorf("grant %s not written by a bucket publish: %w", id, errInvalidEntry)
	}
	grant, err := decodeEntry(id, entry.Data)
	return grant, err == nil, err
}

func published(entry rawEntry, id credential.ID) bool {
	return len(entry.Header) == publishHeaders &&
		holdsOnly(entry.Header, jetstream.MsgIDHeader, string(id)) &&
		holdsOnly(entry.Header, jetstream.ExpectedStreamHeader, StreamName) &&
		holdsOnly(entry.Header, jetstream.ExpectedLastSubjSeqHeader, strconv.Itoa(emptySubject))
}

func holdsOnly(header nats.Header, key, value string) bool {
	values := header[key]
	return len(values) == 1 && values[0] == value
}

func (r bucketReader) lookup(ctx context.Context, subject string) (rawEntry, bool, error) {
	entry, found, err := leaderGet(ctx, r.nc, r.api, r.stream, subject)
	if err != nil || !found || removed(entry) {
		return rawEntry{}, false, err
	}
	return entry, true, nil
}

func (r bucketReader) leaderInfo(ctx context.Context, subjects string) (*jetstream.StreamInfo, configVerdict, error) {
	info, err := r.info(ctx, subjects)
	if err != nil {
		return nil, configVerdict{}, err
	}
	if err := natsjs.LeaderWithQuorum(info); err != nil {
		return nil, configVerdict{}, err
	}
	return info, verdictOf(&info.Config), nil
}

func verdictOf(actual *jetstream.StreamConfig) configVerdict {
	return checkConfig(new(desiredConfig(actual.Replicas)), actual)
}

func refuseDrift(verdict *configVerdict) error {
	if fields := verdict.blocksReading(); len(fields) > 0 {
		return fmt.Errorf("%s: %w", strings.Join(fields, ","), ErrBucketDrift)
	}
	return nil
}

func (r bucketReader) info(ctx context.Context, subjects string) (*jetstream.StreamInfo, error) {
	var response infoResponse
	if err := request(ctx, r.nc, r.api.StreamInfo(r.stream), infoRequest{
		SubjectsFilter: subjects,
	}, &response); err != nil {
		return nil, err
	}
	if response.Error == nil {
		return &response.StreamInfo, nil
	}
	if jetstream.ErrorCode(response.Error.ErrCode) == jetstream.JSErrCodeStreamNotFound {
		return nil, fmt.Errorf("stream %s: %w", r.stream, ErrBucketMissing)
	}
	return nil, fmt.Errorf("info of %s: %w", r.stream, response.Error.asError())
}

func stateOf(info *jetstream.StreamInfo) bucketState {
	return bucketState{
		LastSeq:  info.State.LastSeq,
		FirstSeq: info.State.FirstSeq,
		Msgs:     info.State.Msgs,
		Created:  info.Created,
	}
}
