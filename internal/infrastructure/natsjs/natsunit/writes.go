package natsunit

import (
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/feed"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
)

type writeLink string

const (
	writePublish writeLink = "publish"
	writeFeed    writeLink = "feed"
)

type linkWrite struct {
	Link  writeLink
	Bytes int64
}

type largestWritePerLink map[writeLink]int64

func writesOf(duties rights.Duties) []linkWrite {
	var writes []linkWrite
	if duties.WritesJournal {
		writes = append(writes, journalWrites()...)
	}
	if duties.HoldsPartition {
		writes = append(writes, partitionWrites()...)
	}
	return writes
}

func journalWrites() []linkWrite {
	return []linkWrite{
		{
			Link:  writePublish,
			Bytes: journal.MaxMessageBytes(),
		},
	}
}

func partitionWrites() []linkWrite {
	return []linkWrite{
		{
			Link:  writePublish,
			Bytes: checkpoint.ChunkMessageBytes(),
		},
		{
			Link:  writeFeed,
			Bytes: feed.DeadLetterBytes(),
		},
	}
}

func largestPerLink(writes []linkWrite) largestWritePerLink {
	largest := largestWritePerLink{}
	for _, write := range writes {
		largest[write.Link] = max(largest[write.Link], write.Bytes)
	}
	return largest
}
