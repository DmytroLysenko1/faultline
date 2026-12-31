package rolestack

func (s *Stack) Readiness() func() bool {
	return func() bool {
		return s.Life.Ready() && allReady(s.Layers)
	}
}

func allReady(current []Layer) bool {
	for index := range current {
		if !current[index].isReady() {
			return false
		}
	}
	return true
}

func (l *Layer) isReady() bool {
	return l.Ready == nil || l.Ready()
}

func (s *Stack) currentLayers() []Layer {
	return s.Layers
}
