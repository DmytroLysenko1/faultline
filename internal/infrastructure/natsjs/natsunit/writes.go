package natsunit

import (
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/feed"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
)

type WriteLink string

const (
	WritePublish WriteLink = "publish"
	WriteFeed    WriteLink = "feed"
)

type Write struct {
	Link  WriteLink
	Bytes int64
}

type linkWrites map[WriteLink]int64

func JournalWrites() []Write {
	return []Write{
		{
			Link:  WritePublish,
			Bytes: journal.MaxMessageBytes(),
		},
	}
}

func PartitionWrites() []Write {
	return []Write{
		{
			Link:  WritePublish,
			Bytes: checkpoint.ChunkMessageBytes(),
		},
		{
			Link:  WriteFeed,
			Bytes: feed.DeadLetterBytes(),
		},
	}
}

func largestPerLink(writes []Write) linkWrites {
	largest := linkWrites{}
	for _, write := range writes {
		largest[write.Link] = max(largest[write.Link], write.Bytes)
	}
	return largest
}
