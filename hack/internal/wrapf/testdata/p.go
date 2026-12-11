package p

import "fmt"

const constFormat = "const: %w"

func wrapOne(err error) error {
	return fmt.Errorf("a: %w", err)
}

func wrapTwo(first, second error) error {
	return fmt.Errorf("%w and %w", first, second)
}

func mixed(name string, err error, count int) error {
	return fmt.Errorf("%s: %w %d", name, err, count)
}

func percent(err error, count int) error {
	return fmt.Errorf("100%% of %d: %w", count, err)
}

func flags(width int, ratio float64, err error) error {
	return fmt.Errorf("%+5d %-8.2f %w", width, ratio, err)
}

func fewer(err error) error {
	return fmt.Errorf("%w %w", err)
}

func trailing(err error) error {
	return fmt.Errorf("lonely%", err)
}

func variable(format string, err error) error {
	return fmt.Errorf(format, err)
}

func constant(err error) error {
	return fmt.Errorf(constFormat, err)
}

func bare() error {
	return fmt.Errorf("plain")
}

func notFormat(err error) error {
	return fmt.Errorf(1+1, err)
}
