package client

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
)

type benchContentFile struct {
	path    []string
	content []byte
}

func buildBenchTorrent(
	tb testing.TB,
	name string,
	contentFiles []benchContentFile,
	manifest []byte,
) ([]byte, string, metainfo.Info) {
	tb.Helper()
	contents := make(map[string][]byte, len(contentFiles))
	info := metainfo.Info{PieceLength: 4 << 20, Name: name}
	for _, file := range contentFiles {
		relative, err := validatedTorrentRelativePath(file.path)
		if err != nil {
			tb.Fatalf("invalid content path: %v", err)
		}
		info.Files = append(info.Files, metainfo.FileInfo{
			Path:   file.path,
			Length: int64(len(file.content)),
		})
		contents[relative] = file.content
	}
	info.Files = append(info.Files, metainfo.FileInfo{
		Path:   []string{"manifest"},
		Length: int64(len(manifest)),
	})
	contents["manifest"] = manifest
	if err := info.GeneratePieces(func(fileInfo metainfo.FileInfo) (io.ReadCloser, error) {
		relative, err := validatedTorrentRelativePath(fileInfo.BestPath())
		if err != nil {
			return nil, err
		}
		return io.NopCloser(bytes.NewReader(contents[relative])), nil
	}); err != nil {
		tb.Fatalf("generate pieces: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		tb.Fatalf("encode info: %v", err)
	}
	metaInfo := &metainfo.MetaInfo{
		Announce:  "https://tracker.example/announce",
		InfoBytes: infoBytes,
	}
	var encoded bytes.Buffer
	if err := metaInfo.Write(&encoded); err != nil {
		tb.Fatalf("encode torrent: %v", err)
	}
	return encoded.Bytes(), metaInfo.HashInfoBytes().HexString(), info
}

func BenchmarkPrepareReusedFiles10000Files(b *testing.B) {
	const fileCount = 10_000
	root := b.TempDir()
	if err := os.MkdirAll(filepath.Join(root, TorrentsDirName), 0o755); err != nil {
		b.Fatalf("create torrents dir: %v", err)
	}
	contentFiles := make([]benchContentFile, 0, fileCount)
	for index := 0; index < fileCount; index++ {
		content := []byte(fmt.Sprintf("content-%d", index))
		sum := sha256.Sum256(content)
		hash := hex.EncodeToString(sum[:])
		contentFiles = append(contentFiles, benchContentFile{
			path:    []string{hash[:2], hash},
			content: content,
		})
	}
	sourceManifest := []byte("source manifest\n")
	sourceTorrent, sourceHash, sourceInfo := buildBenchTorrent(b, "coll-000001", contentFiles, sourceManifest)
	targetManifest := []byte("target manifest\n")
	_, targetHash, targetInfo := buildBenchTorrent(b, "coll-000002", contentFiles, targetManifest)
	if err := os.WriteFile(torrentPath(root, sourceHash), sourceTorrent, 0o644); err != nil {
		b.Fatalf("write source torrent metadata: %v", err)
	}
	sourceDir := filepath.Join(root, sourceHash)
	if err := os.MkdirAll(sourceDir, 0o755); err != nil {
		b.Fatalf("create source dataset dir: %v", err)
	}
	for _, file := range contentFiles {
		relative, err := validatedTorrentRelativePath(file.path)
		if err != nil {
			b.Fatalf("invalid content path: %v", err)
		}
		finalPath := filepath.Join(sourceDir, filepath.FromSlash(relative))
		if err := os.MkdirAll(filepath.Dir(finalPath), 0o755); err != nil {
			b.Fatalf("create source dir: %v", err)
		}
		if err := os.WriteFile(finalPath, file.content, 0o444); err != nil {
			b.Fatalf("write source file: %v", err)
		}
	}
	if err := os.WriteFile(filepath.Join(sourceDir, "manifest"), sourceManifest, 0o444); err != nil {
		b.Fatalf("write source manifest: %v", err)
	}
	if len(sourceInfo.Files) != fileCount+1 {
		b.Fatalf("source files = %d, want %d", len(sourceInfo.Files), fileCount+1)
	}
	storage := newPrivateStorage(root)
	b.Cleanup(func() { _ = storage.Close() })
	targetDir := filepath.Join(root, targetHash)
	b.ResetTimer()
	for index := 0; index < b.N; index++ {
		b.StopTimer()
		if err := os.RemoveAll(targetDir); err != nil {
			b.Fatalf("clean target: %v", err)
		}
		b.StartTimer()
		if err := storage.prepareReusedFiles(targetHash, targetInfo); err != nil {
			b.Fatalf("prepare reused files: %v", err)
		}
		b.StopTimer()
		for _, file := range contentFiles {
			relative, err := validatedTorrentRelativePath(file.path)
			if err != nil {
				b.Fatalf("invalid content path: %v", err)
			}
			reused, err := os.ReadFile(filepath.Join(targetDir, filepath.FromSlash(relative)+".part"))
			if err != nil || !bytes.Equal(reused, file.content) {
				b.Fatalf("reused content %s = %q, %v", relative, reused, err)
			}
		}
		b.StartTimer()
	}
}
