package caller

import "example.com/faultline/owner"

func Publish(tenant string) ([]byte, error) {
	if err := owner.ValidateTenant(tenant); err != nil {
		return nil, err
	}
	return owner.Encode(tenant)
}
