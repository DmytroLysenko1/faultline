package proc

type Writer interface {
	Write(p []byte) (int, error)
	Close() error
}

type sink interface {
	Begin() (interface{ Write(p []byte) (int, error); Close() error }, error)
}

type Saver struct {
	sink sink
}

func New(s sink) *Saver {
	return &Saver{sink: s}
}

func (s *Saver) Save(body []byte) error {
	w, err := s.sink.Begin()
	if err != nil {
		return err
	}
	if _, err := w.Write(body); err != nil {
		return err
	}
	return w.Close()
}
