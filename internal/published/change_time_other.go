//go:build !linux && !darwin

package published

import "os"

func sameFileChangeTime(_, _ os.FileInfo) bool {
	return true
}
