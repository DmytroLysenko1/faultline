package missing

import (
	"os"

	"example.invalid/nowhere"
)

func Stop() {
	nowhere.Close()
	os.Exit(1)
}
