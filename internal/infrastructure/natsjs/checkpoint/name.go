package checkpoint

import "strings"

const (
	ownNameBytes    = 26
	ownNameAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"
	libNameBytes    = 22
	libNameAlphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
)

func ValidName(name string) bool {
	return spelled(name, ownNameBytes, ownNameAlphabet) || spelled(name, libNameBytes, libNameAlphabet)
}

func spelled(name string, bytes int, alphabet string) bool {
	return len(name) == bytes && strings.Trim(name, alphabet) == ""
}
