package quitter

import "os"

func Quit(code int) {
	os.Exit(code)
}
