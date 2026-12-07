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

const statOp = "stat"

var ErrNotRegular = errors.New("not a regular file")

func Check(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return &fs.PathError{
			Op:   statOp,
			Path: path,
			Err:  fmt.Errorf("%w (%s)", ErrNotRegular, info.Mode().Type()),
		}
	}
	return nil
}

func OperatorRefusal(err error) error {
	if systemFailure(err) {
		return err
	}
	return fielderr.Refused(err)
}

func FieldRefusal(field fielderr.Name, err error) error {
	if err == nil {
		return nil
	}
	if systemFailure(err) {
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

func systemFailure(err error) bool {
	_, onPath := errors.AsType[*fs.PathError](err)
	return onPath && !slices.ContainsFunc(operatorMistakes(), func(mistake error) bool {
		return errors.Is(err, mistake)
	})
}

func operatorMistakes() []error {
	return []error{
		fs.ErrNotExist,
		fs.ErrPermission,
		fs.ErrExist,
		ErrNotRegular,
		syscall.ENOTDIR,
		syscall.ENAMETOOLONG,
		syscall.ELOOP,
		syscall.EROFS,
	}
}
