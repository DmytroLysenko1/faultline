package caller

import "example.com/faultline/owner"

func Publish(tenant string) ([]byte, error) {
	return owner.Encode(tenant)
}
