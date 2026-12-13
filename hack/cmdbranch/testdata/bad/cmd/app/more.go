package main

import (
	"errors"
	"os"
	"slices"
	"strconv"
)

var verbose = os.Getenv("V") == "1"

func supported(mode string) bool {
	return slices.Contains([]string{"a", "b"}, mode)
}

func timeoutOf(raw string) (int, error) {
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 4, nil
	}
	return value, nil
}

func parsed(raw string) (int, error) {
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, errors.Join(errors.New("parse"), err)
	}
	return value, nil
}

var errCredentials = errors.New("credentials in url")

func checkUser(user string) error {
	if len(user) > 0 {
		return errCredentials
	}
	return nil
}
