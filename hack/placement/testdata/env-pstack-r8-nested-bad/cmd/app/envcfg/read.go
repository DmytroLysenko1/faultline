package envcfg

import "os"

func Budget() string {
	return os.Getenv("BUDGET")
}
