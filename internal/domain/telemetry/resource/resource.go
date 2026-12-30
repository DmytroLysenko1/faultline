package resource

import (
	"cmp"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/DmytroLysenko1/faultline/pkg/dnslabel"
)

var ErrInvalid = errors.New("invalid resource")

const (
	MaxServiceNameBytes      = 255
	MaxServiceNamespaceBytes = 255
	maxK8sNamespaceBytes     = dnslabel.MaxBytes
	maxK8sPodNameBytes       = 253
	serviceFieldCount        = 2
	k8sFieldCount            = 2
	namespaceSeparator       = "/"

	asciiLastControl = 0x1F
	asciiDelete      = 0x7F
)

type Resource struct {
	ServiceName      string
	ServiceNamespace string
	K8sNamespaceName string
	K8sPodName       string
}

type ServiceRef struct {
	Namespace string
	Name      string
}

type identity struct {
	Field    string
	Value    string
	MaxBytes int
	Required bool
}

func (r Resource) Validate() error {
	service := ServiceRef{
		Namespace: r.ServiceNamespace,
		Name:      r.ServiceName,
	}.identities("service.name", "service.namespace")
	if err := validateAll(service[:]); err != nil {
		return err
	}
	k8s := r.k8sIdentities()
	return validateAll(k8s[:])
}

func (r Resource) ServiceRef() ServiceRef {
	return ServiceRef{
		Namespace: cmp.Or(r.K8sNamespaceName, r.ServiceNamespace),
		Name:      r.ServiceName,
	}
}

func (s ServiceRef) String() string {
	if s.Namespace == "" {
		return s.Name
	}
	return s.Namespace + namespaceSeparator + s.Name
}

func (s ServiceRef) Validate() error {
	service := s.identities("name", "namespace")
	return validateAll(service[:])
}

func (s ServiceRef) identities(nameField, namespaceField string) [serviceFieldCount]identity {
	return [...]identity{
		{
			Field:    nameField,
			Value:    s.Name,
			MaxBytes: MaxServiceNameBytes,
			Required: true,
		},
		{
			Field:    namespaceField,
			Value:    s.Namespace,
			MaxBytes: MaxServiceNamespaceBytes,
		},
	}
}

func (r Resource) k8sIdentities() [k8sFieldCount]identity {
	return [...]identity{
		{
			Field:    "k8s.namespace.name",
			Value:    r.K8sNamespaceName,
			MaxBytes: maxK8sNamespaceBytes,
		},
		{
			Field:    "k8s.pod.name",
			Value:    r.K8sPodName,
			MaxBytes: maxK8sPodNameBytes,
		},
	}
}

func validateAll(identities []identity) error {
	for i := range identities {
		if err := identities[i].validate(); err != nil {
			return err
		}
	}
	return nil
}

func (i identity) validate() error {
	if i.Required && i.Value == "" {
		return fmt.Errorf("%w: %s: missing", ErrInvalid, i.Field)
	}
	return i.validateText()
}

func (i identity) validateText() error {
	if len(i.Value) > i.MaxBytes {
		return fmt.Errorf("%w: %s: %d bytes > %d", ErrInvalid, i.Field, len(i.Value), i.MaxBytes)
	}
	if !utf8.ValidString(i.Value) {
		return fmt.Errorf("%w: %s: invalid UTF-8", ErrInvalid, i.Field)
	}
	if strings.ContainsFunc(i.Value, isControlCharacter) {
		return fmt.Errorf("%w: %s: control character", ErrInvalid, i.Field)
	}
	return nil
}

func isControlCharacter(r rune) bool {
	return r <= asciiLastControl || r == asciiDelete
}
