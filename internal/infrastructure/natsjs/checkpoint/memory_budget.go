package checkpoint

import (
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	framed "github.com/DmytroLysenko1/faultline/pkg/checkpoint"
)

func WorstHeapBytes() int64 {
	return spoolBuffer + framed.WriterHeapBytes() + chunkSize
}

func ChunkBytes() int64 {
	return chunkSize
}

func ChunkMessageBytes() int64 {
	return ChunkBytes() + natsjs.HeaderBudget
}
