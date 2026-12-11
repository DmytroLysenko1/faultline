package a

import "sync"

func Run(work func()) {
	var group sync.WaitGroup
	group.Go(work)
	group.Wait()
}
