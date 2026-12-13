package caller

import (
	"errors"
	"fmt"

	"example.com/faultline/owner"
)

var ErrInvalidOptions = errors.New("invalid options")

type FieldError struct {
	Field string
	Err   error
}

func (e *FieldError) Error() string {
	return e.Field + ": " + e.Err.Error()
}

func (e *FieldError) Unwrap() error {
	return e.Err
}

type Options struct {
	Topology owner.Topology
	Tenant   string
}

type Client struct {
	Options Options
}

func (o *Options) Validate() error {
	if err := o.Topology.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidOptions, err)
	}
	return owner.ValidateTenant(o.Tenant)
}

func (o *Options) validateJoined() error {
	return errors.Join(o.Topology.Validate(), owner.ValidateTenant(o.Tenant))
}

func (o *Options) checkField() error {
	if err := o.Topology.Validate(); err != nil {
		return &FieldError{Field: "topology", Err: err}
	}
	return o.validateJoined()
}

func New(options Options) (*Client, error) {
	if err := options.checkField(); err != nil {
		return nil, err
	}
	if err := owner.ValidateTenant(options.Tenant); err != nil {
		return nil, fmt.Errorf("tenant %q: %w", options.Tenant, err)
	}
	return &Client{Options: options}, nil
}
