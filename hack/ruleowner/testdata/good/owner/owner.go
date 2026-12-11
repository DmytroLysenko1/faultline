package owner

import "errors"

var ErrEmpty = errors.New("empty tenant")

func ValidateTenant(tenant string) error {
	if tenant == "" {
		return ErrEmpty
	}
	return nil
}

func Encode(tenant string) ([]byte, error) {
	if err := ValidateTenant(tenant); err != nil {
		return nil, err
	}
	return []byte(tenant), nil
}
