//go:build linux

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
	return int64(leftStat.Ctim.Sec) == int64(rightStat.Ctim.Sec) &&
		int64(leftStat.Ctim.Nsec) == int64(rightStat.Ctim.Nsec)
}
