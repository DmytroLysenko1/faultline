package envcfg

import "os"

type lookupFunc func(name string) (string, bool)

type Source struct {
	Lookup lookupFunc
}

func Budget() string {
	source := Source{
		Lookup: os.LookupEnv,
	}
	value, _ := source.Lookup("BUDGET")
	return value
}
