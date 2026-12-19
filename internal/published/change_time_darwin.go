//go:build darwin

package published

import (
	"os"
	"syscall"
)

func sameFileChangeTime(left, right os.FileInfo) bool {
	leftStat, leftOK := left.Sys().(*syscall.Stat_t)
	rightStat, rightOK := right.Sys().(*syscall.Stat_t)
	if !leftOK || !rightOK {
		return false
	}
	return int64(leftStat.Ctimespec.Sec) == int64(rightStat.Ctimespec.Sec) &&
		int64(leftStat.Ctimespec.Nsec) == int64(rightStat.Ctimespec.Nsec)
}
