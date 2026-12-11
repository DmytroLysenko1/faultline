package natsjs

type Compression string

const (
	CompressionNone Compression = "none"
	CompressionS2   Compression = "s2"
)

type compressionRow struct {
	compression Compression
	name        string
	store       int
}

func compressionRows() []compressionRow {
	return []compressionRow{
		{compression: CompressionNone, name: "none", store: 0},
		{compression: CompressionS2, name: "s2", store: 1},
	}
}

func (c Compression) Store() int {
	for _, row := range compressionRows() {
		if row.compression == c {
			return row.store
		}
	}
	return 0
}
