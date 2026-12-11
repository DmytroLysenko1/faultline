package report

import "example.com/n/proc"

type Reporter struct {
	Out proc.Writer
}

func (r Reporter) Report(line string) error {
	_, err := r.Out.Write([]byte(line))
	return err
}
