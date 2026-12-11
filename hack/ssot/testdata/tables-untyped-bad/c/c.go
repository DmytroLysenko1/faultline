package c

import "example.com/u/a"

func Labels() map[string]string {
	return map[string]string{
		a.Publish: "pub",
		a.Feed:    "fd",
		a.Control: "ctl",
	}
}
