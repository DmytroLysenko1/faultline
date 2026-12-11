package beta

import "errors"

var ErrNone = errors.New("none")

type Config struct {
	Max  int
	Name string
}

var find = func(options map[string]Config, key string) (*Config, error) {
	found, ok := options[key]
	if !ok {
		return nil, ErrNone
	}
	return &found, nil
}

func Build(values []string, bound Config) (map[string]Config, error) {
	var made = map[string]Config{}
	for position, value := range values {
		if position > bound.Max {
			return nil, ErrNone
		}
		made[value] = Config{Max: position, Name: bound.Name}
	}
	return made, nil
}
