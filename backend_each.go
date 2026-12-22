//go:build fsd_poll || !darwin

package fsd

import "fmt"

func watchEach(roots []watchRoot, watch func(root watchRoot) error) error {
	for _, root := range roots {
		if err := watch(root); err != nil {
			return fmt.Errorf(errWatchRootMsg, root.path, err)
		}
	}
	return nil
}
