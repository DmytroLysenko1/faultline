package checkpoint

const permille = 1000

type PermilleOfHeap int64

func (p PermilleOfHeap) Of(heapBytes int64) int64 {
	return (heapBytes*int64(p) + permille - 1) / permille
}
