// Package manifest formats dataset manifests in the sha256sum text format.
package manifest

import "strings"

// Line returns one escaped sha256sum manifest line, including its newline.
func Line(hash, path string) string {
	var escaped strings.Builder
	needsEscape := false
	for index := 0; index < len(path); index++ {
		switch path[index] {
		case '\\':
			escaped.WriteString("\\\\")
			needsEscape = true
		case '\n':
			escaped.WriteString("\\n")
			needsEscape = true
		case '\r':
			escaped.WriteString("\\r")
			needsEscape = true
		default:
			escaped.WriteByte(path[index])
		}
	}
	prefix := ""
	if needsEscape {
		prefix = "\\"
	}
	return prefix + hash + "  " + escaped.String() + "\n"
}
