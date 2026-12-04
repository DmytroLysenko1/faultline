package rolestack

func (s *Stack) Readiness() func() bool {
	return func() bool {
		return s.Life.Ready() && allReady(s.Layers)
	}
}

func allReady(current []Layer) bool {
	for index := range current {
		if !layerReady(&current[index]) {
			return false
		}
	}
	return true
}

func layerReady(current *Layer) bool {
	return current.Ready == nil || current.Ready()
}

func (s *Stack) currentLayers() []Layer {
	return s.Layers
}
