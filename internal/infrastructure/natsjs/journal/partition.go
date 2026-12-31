package journal

import (
	"context"
	"fmt"
	"sync"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/record"
)

type partitionSpans struct {
	partition uint16
	spans     []span.Span
}

func groupByPartition(spans []span.Span, partitions int) []partitionSpans {
	if len(spans) == 0 {
		return nil
	}
	if partitions == 1 {
		return []partitionSpans{{
			spans: spans,
		}}
	}
	partitionOf := make([]uint16, len(spans))
	var counts partitionCounts
	for index := range spans {
		partitionOf[index] = record.PartitionOf(spans[index].TraceID, partitions)
		counts[partitionOf[index]]++
	}
	touched := counts.touched()
	if touched == 1 {
		return []partitionSpans{{
			partition: partitionOf[0],
			spans:     spans,
		}}
	}
	return scatter(spans, partitionOf, &counts, touched)
}

type partitionCounts [natsjs.MaxPartitions]int

func (c *partitionCounts) touched() int {
	touched := 0
	for _, count := range c {
		if count > 0 {
			touched++
		}
	}
	return touched
}

func scatter(spans []span.Span, partitionOf []uint16, counts *partitionCounts, touched int) []partitionSpans {
	sorted := make([]span.Span, len(spans))
	groups := make([]partitionSpans, 0, touched)
	var next partitionCounts
	offset := 0
	for partition := range uint16(natsjs.MaxPartitions) {
		next[partition] = offset
		if counts[partition] > 0 {
			groups = append(groups, partitionSpans{
				partition: partition,
				spans:     sorted[offset : offset+counts[partition]],
			})
		}
		offset += counts[partition]
	}
	for index := range spans {
		sorted[next[partitionOf[index]]] = spans[index]
		next[partitionOf[index]]++
	}
	return groups
}

func (j *Journal) publishAll(ctx context.Context, groups []partitionSpans) []error {
	errs := make([]error, len(groups))
	if len(groups) == 1 {
		errs[0] = j.publishPartition(ctx, &groups[0])
		return errs
	}
	var publishes sync.WaitGroup
	for index := range groups {
		publishes.Go(func() {
			errs[index] = j.publishPartition(ctx, &groups[index])
		})
	}
	publishes.Wait()
	return errs
}

func (j *Journal) publishPartition(ctx context.Context, group *partitionSpans) error {
	reached := false
	err := j.encoder.Encode(j.options.Tenant, group.partition, group.spans, j.options.Clock.Now(),
		j.options.RulesVersion, func(data []byte, msgID string) error {
			reached = true
			return j.publishRecord(ctx, group.partition, data, msgID)
		})
	if err == nil {
		return nil
	}
	if reached {
		return fmt.Errorf("publish partition %d: %w", group.partition, err)
	}
	return fmt.Errorf("encode partition %d: %w", group.partition, toIngest(err))
}

func (j *Journal) publishRecord(ctx context.Context, partition uint16, data []byte, msgID string) error {
	started := j.options.Clock.Now()
	duplicate, err := j.publisher.Publish(ctx, partition, data, msgID)
	j.counters.record(j.options.Clock.Now().Sub(started), duplicate, err)
	if err == nil {
		return nil
	}
	return toIngest(err)
}
