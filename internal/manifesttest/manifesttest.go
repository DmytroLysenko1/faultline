package manifesttest

import (
	"bytes"
	"errors"
	"io"
	"maps"
	"testing"

	"go.yaml.in/yaml/v3"
)

type Env map[string]string

type ConfigMap map[string]string

type ConfigMaps map[string]ConfigMap

type ConfigMapSource struct {
	ConfigMapRef struct {
		Name string `yaml:"name"`
	} `yaml:"configMapRef"`
}

type Variable struct {
	Name  string `yaml:"name"`
	Value string `yaml:"value"`
}

type EnvSources struct {
	EnvFrom []ConfigMapSource `yaml:"envFrom"`
	Env     []Variable        `yaml:"env"`
}

func (s *EnvSources) ConfigMapNames() []string {
	names := make([]string, 0, len(s.EnvFrom))
	for _, source := range s.EnvFrom {
		names = append(names, source.ConfigMapRef.Name)
	}
	return names
}

func (s *EnvSources) Resolve(configMaps ConfigMaps) Env {
	env := Env{}
	for _, name := range s.ConfigMapNames() {
		maps.Copy(env, configMaps[name])
	}
	for _, variable := range s.Env {
		env[variable.Name] = variable.Value
	}
	return env
}

func Decode[T any](tb testing.TB, name string, raw []byte) []T {
	tb.Helper()
	decoder := yaml.NewDecoder(bytes.NewReader(raw))
	documents := []T{}
	for {
		var document T
		err := decoder.Decode(&document)
		if errors.Is(err, io.EOF) {
			return documents
		}
		if err != nil {
			tb.Fatalf("decode %s: %v", name, err)
		}
		documents = append(documents, document)
	}
}
