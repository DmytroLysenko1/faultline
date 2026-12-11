package order

import "errors"

const maxOrderItems = 100

var ErrTooManyItems = errors.New("order has too many items")

type Order struct {
	ID    string
	Items []string
}

func (o *Order) Add(item string) error {
	if len(o.Items) >= maxOrderItems {
		return ErrTooManyItems
	}
	o.Items = append(o.Items, item)
	return nil
}

func (o *Order) Count() int {
	return len(o.Items)
}
