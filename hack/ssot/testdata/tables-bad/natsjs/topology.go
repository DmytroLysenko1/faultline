package natsjs

import "errors"

type Compression string

type storeCompression int

const (
	CompressionNone Compression = "none"
	CompressionS2   Compression = "s2"
)

const (
	noCompression storeCompression = iota
	s2Compression
)

var ErrUnknownCompression = errors.New("unknown compression")

func compressions() map[Compression]storeCompression {
	return map[Compression]storeCompression{
		CompressionNone: noCompression,
		CompressionS2:   s2Compression,
	}
}

func compressionNames() map[string]Compression {
	return map[string]Compression{
		"none": CompressionNone,
		"s2":   CompressionS2,
	}
}

func ParseCompression(raw string) (Compression, error) {
	parsed, ok := compressionNames()[raw]
	if !ok {
		return "", ErrUnknownCompression
	}
	return parsed, nil
}

func (c Compression) Store() storeCompression {
	return compressions()[c]
}
