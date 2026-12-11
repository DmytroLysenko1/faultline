package tokens

import "example.com/faultline/natsjs"

func compressionLabels() map[natsjs.Compression]string {
	return map[natsjs.Compression]string{
		natsjs.CompressionNone: "none",
		natsjs.CompressionS2:   "s2",
	}
}

func Label(c natsjs.Compression) string {
	return compressionLabels()[c]
}
