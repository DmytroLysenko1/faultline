package main

import "os"

func identityOf(user, creds string) string {
	if creds != "" {
		return "creds"
	}
	return user
}

func main() {
	if _, err := os.Stat("x"); err != nil {
		os.Exit(1)
	}
	_ = identityOf("u", "")
}
