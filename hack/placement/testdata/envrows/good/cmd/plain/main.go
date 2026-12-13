package main

import "os"

func main() {
	_ = os.Getenv("PLAIN_SECRET")
}
