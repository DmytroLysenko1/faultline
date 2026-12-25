package sketch

import "encoding/binary"

func (a *Arena) AppendBins(to []byte, s *Sketch) []byte {
	a.generations.check(s)
	entries := a.entries(s)
	to = binary.AppendUvarint(to, uint64(s.zero))
	to = binary.AppendUvarint(to, uint64(len(entries)))
	previous := uint16(0)
	for _, e := range entries {
		to = binary.AppendUvarint(to, uint64(e.index()-previous))
		to = binary.AppendUvarint(to, e.count())
		previous = e.index()
	}
	return to
}
