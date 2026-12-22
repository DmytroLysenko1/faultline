package otlp

type routePath string

const tracesPath routePath = "/v1/traces"

func (p routePath) String() string {
	return string(p)
}
