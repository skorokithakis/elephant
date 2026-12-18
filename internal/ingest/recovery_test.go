package ingest_test

import (
	"bytes"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// recoverDataset reconstructs a dataset from only its torrent and seed directory.
func recoverDataset(t *testing.T, torrentPath, seedDir string) map[string][]byte {
	t.Helper()
	_, info := readTorrentInfo(t, torrentPath)
	if !info.HasV1() || info.HasV2() {
		t.Fatalf("torrent %s is not BitTorrent v1 only", torrentPath)
	}
	if info.PieceLength <= 0 || len(info.Files) == 0 {
		t.Fatalf("torrent %s has piece length %d and %d files", torrentPath, info.PieceLength, len(info.Files))
	}

	torrentFiles := make(map[string][]byte, len(info.Files))
	var stream bytes.Buffer
	for _, file := range info.Files {
		for _, part := range file.Path {
			if part == "" || part == "." || part == ".." {
				t.Fatalf("torrent %s has unsafe file path %v", torrentPath, file.Path)
			}
		}
		path := strings.Join(file.Path, "/")
		content, err := os.ReadFile(filepath.Join(seedDir, filepath.FromSlash(path)))
		if err != nil {
			t.Fatalf("read seed file %s for %s: %v", path, torrentPath, err)
		}
		if int64(len(content)) != file.Length {
			t.Fatalf("seed file %s length = %d, want %d", path, len(content), file.Length)
		}
		torrentFiles[path] = content
		stream.Write(content)
	}
	if int64(stream.Len()) != info.TotalLength() {
		t.Fatalf("torrent %s stream length = %d, want %d", torrentPath, stream.Len(), info.TotalLength())
	}

	pieceLength := int(info.PieceLength)
	pieceCount := (stream.Len() + pieceLength - 1) / pieceLength
	if len(info.Pieces) != pieceCount*20 {
		t.Fatalf("torrent %s has %d piece bytes, want %d", torrentPath, len(info.Pieces), pieceCount*20)
	}
	all := stream.Bytes()
	for index := 0; index < pieceCount; index++ {
		start := index * pieceLength
		end := start + pieceLength
		if end > len(all) {
			end = len(all)
		}
		sum := sha1.Sum(all[start:end])
		if !bytes.Equal(sum[:], info.Pieces[index*20:(index+1)*20]) {
			t.Fatalf("torrent %s piece %d hash mismatch", torrentPath, index)
		}
	}

	manifest, found := torrentFiles["manifest"]
	if !found {
		t.Fatalf("torrent %s has no manifest", torrentPath)
	}
	entries := parseManifest(t, manifest)
	recovered := make(map[string][]byte, len(entries))
	referenced := map[string]struct{}{"manifest": {}}
	for path, hash := range entries {
		if filepath.IsAbs(path) {
			t.Fatalf("manifest path %q is absolute", path)
		}
		for _, part := range strings.Split(path, "/") {
			if part == ".." {
				t.Fatalf("manifest path %q escapes the collection root", path)
			}
		}
		contentPath := hash[:2] + "/" + hash
		content, found := torrentFiles[contentPath]
		if !found {
			t.Fatalf("manifest path %q references missing torrent file %s", path, contentPath)
		}
		sum := sha256.Sum256(content)
		if hex.EncodeToString(sum[:]) != hash {
			t.Fatalf("content for %q does not match manifest hash %s", path, hash)
		}
		recovered[path] = content
		referenced[contentPath] = struct{}{}
	}
	for path := range torrentFiles {
		if _, found := referenced[path]; !found {
			t.Fatalf("torrent %s contains unreferenced file %s", torrentPath, path)
		}
	}
	return recovered
}

func parseManifest(t *testing.T, manifest []byte) map[string]string {
	t.Helper()
	text := string(manifest)
	if text == "" || !strings.HasSuffix(text, "\n") {
		t.Fatalf("manifest is empty or lacks final newline: %q", text)
	}
	lines := strings.Split(strings.TrimSuffix(text, "\n"), "\n")
	entries := make(map[string]string, len(lines))
	for _, line := range lines {
		escaped := false
		if strings.HasPrefix(line, "\\") {
			escaped = true
			line = line[1:]
		}
		if len(line) < 67 || line[64:66] != "  " {
			t.Fatalf("malformed manifest line %q", line)
		}
		hash := line[:64]
		if _, err := hex.DecodeString(hash); err != nil {
			t.Fatalf("manifest hash %q is invalid: %v", hash, err)
		}
		path := line[66:]
		if escaped {
			path = unescapeManifestPath(t, path)
		}
		if path == "" {
			t.Fatalf("manifest has an empty path for %s", hash)
		}
		if _, duplicate := entries[path]; duplicate {
			t.Fatalf("manifest lists path %q twice", path)
		}
		entries[path] = hash
	}
	return entries
}

func unescapeManifestPath(t *testing.T, path string) string {
	t.Helper()
	var builder strings.Builder
	for index := 0; index < len(path); index++ {
		if path[index] != '\\' {
			builder.WriteByte(path[index])
			continue
		}
		index++
		if index >= len(path) {
			t.Fatalf("manifest path %q ends in a backslash", path)
		}
		switch path[index] {
		case '\\':
			builder.WriteByte('\\')
		case 'n':
			builder.WriteByte('\n')
		case 'r':
			builder.WriteByte('\r')
		default:
			t.Fatalf("manifest path %q has unknown escape \\%c", path, path[index])
		}
	}
	return builder.String()
}
