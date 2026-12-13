package alpha

import "errors"

var ErrEmpty = errors.New("empty")

type Options struct {
	Max  int
	Name string
}

var lookup = func(options map[string]Options, key string) (*Options, error) {
	found, ok := options[key]
	if !ok {
		return nil, ErrEmpty
	}
	return &found, nil
}

func Build(items []string, limit Options) (map[string]Options, error) {
	var built = map[string]Options{}
	for index, item := range items {
		if index > limit.Max {
			return nil, ErrEmpty
		}
		built[item] = Options{Max: index, Name: limit.Name}
	}
	return built, nil
}
