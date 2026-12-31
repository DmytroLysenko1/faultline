package fielderrtest

import (
	"strings"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

func Render(err error) []string {
	report := fielderr.NewReport(fielderr.KeepName)
	report.Add(err)
	if report.Refusals == nil {
		return nil
	}
	text := make([]string, 0, len(report.Refusals))
	for _, refusal := range report.Refusals {
		text = append(text, refusal.Error())
	}
	return text
}

func Lines(err error) []string {
	if err == nil {
		return nil
	}
	return strings.Split(err.Error(), "\n")
}
