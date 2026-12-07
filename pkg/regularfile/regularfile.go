package regularfile

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"syscall"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

var ErrNotRegular = errors.New("not a regular file")

func Check(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return OperatorRefusal(err)
	}
	if !info.Mode().IsRegular() {
		return fielderr.Refused(fmt.Errorf("%w (%s)", ErrNotRegular, info.Mode().Type()))
	}
	return nil
}

func OperatorRefusal(err error) error {
	if SystemFailure(err) {
		return err
	}
	return fielderr.Refused(err)
}

func FieldRefusal(field fielderr.Name, err error) error {
	if SystemFailure(err) {
		return &fielderr.UnmarkedError{
			Field: field,
			Err:   err,
		}
	}
	return &fielderr.Error{
		Field: field,
		Err:   err,
	}
}

func SystemFailure(err error) bool {
	_, onPath := errors.AsType[*fs.PathError](err)
	return onPath && !slices.ContainsFunc(operatorMistakes(), func(mistake error) bool {
		return errors.Is(err, mistake)
	})
}

func operatorMistakes() []error {
	return []error{fs.ErrNotExist, fs.ErrPermission, fs.ErrExist, ErrNotRegular, syscall.ENOTDIR}
}
