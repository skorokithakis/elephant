package published_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"

	"github.com/skorokithakis/elephant/internal/ingest"
	"github.com/skorokithakis/elephant/internal/published"
	"github.com/skorokithakis/elephant/internal/torrentmeta"
)

func TestStoreUsesBoundedTorrentValidationAndRetriesFailures(t *testing.T) {
	root := t.TempDir()
	sourceDir := filepath.Join(root, "source")
	seedDir := filepath.Join(root, "seed")
	torrentDir := filepath.Join(root, "torrents")
	if err := os.Mkdir(sourceDir, 0o755); err != nil {
		t.Fatalf("create source: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sourceDir, "a.txt"), []byte("content"), 0o644); err != nil {
		t.Fatalf("write source: %v", err)
	}
	ctx := context.Background()
	store := openCatalogue(t)
	ingested, err := ingest.Run(ctx, store, ingest.Options{
		SourceDir:  sourceDir,
		SeedDir:    seedDir,
		TorrentDir: torrentDir,
		Collection: "coll",
		TrackerURL: "https://tracker.example/announce",
		SizeCap:    1 << 20,
		FileCap:    10,
	})
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	dataset := ingested.Datasets[0]
	torrentPath := filepath.Join(torrentDir, dataset.Name+".torrent")
	original, err := os.ReadFile(torrentPath)
	if err != nil {
		t.Fatalf("read original torrent: %v", err)
	}
	originalInfo, err := os.Stat(torrentPath)
	if err != nil {
		t.Fatalf("stat original torrent: %v", err)
	}

	metaInfo, err := metainfo.Load(bytes.NewReader(original))
	if err != nil {
		t.Fatalf("load original torrent: %v", err)
	}
	metaInfo.UrlList = []string{"https://webseed.example/content"}
	var encoded bytes.Buffer
	if err := metaInfo.Write(&encoded); err != nil {
		t.Fatalf("encode unsupported torrent: %v", err)
	}
	if err := os.WriteFile(torrentPath, encoded.Bytes(), 0o644); err != nil {
		t.Fatalf("write unsupported torrent: %v", err)
	}
	publishedStore := published.NewStoreWithTorrentDirectory(store, torrentDir)
	if err := publishedStore.Refresh(ctx); err != nil {
		t.Fatalf("refresh unsupported torrent: %v", err)
	}
	if dataset, found := publishedStore.Snapshot().Dataset(dataset.InfoHash); !found || dataset.TorrentAvailable {
		t.Fatalf("unsupported top-level torrent reported available: %+v", dataset)
	}

	if err := os.Truncate(torrentPath, torrentmeta.MaxTorrentBytes+1); err != nil {
		t.Fatalf("truncate oversized torrent: %v", err)
	}
	publishedStore = published.NewStoreWithTorrentDirectory(store, torrentDir)
	if err := publishedStore.Refresh(ctx); err != nil {
		t.Fatalf("refresh oversized torrent: %v", err)
	}
	if dataset, found := publishedStore.Snapshot().Dataset(dataset.InfoHash); !found || dataset.TorrentAvailable {
		t.Fatalf("oversized torrent reported available: %+v", dataset)
	}

	fixedModTime := originalInfo.ModTime()
	if err := os.WriteFile(torrentPath, make([]byte, len(original)), 0o644); err != nil {
		t.Fatalf("write corrupt torrent: %v", err)
	}
	if err := os.Chtimes(torrentPath, fixedModTime, fixedModTime); err != nil {
		t.Fatalf("set corrupt torrent time: %v", err)
	}
	publishedStore = published.NewStoreWithTorrentDirectory(store, torrentDir)
	if err := publishedStore.Refresh(ctx); err != nil {
		t.Fatalf("refresh corrupt torrent: %v", err)
	}
	if dataset, found := publishedStore.Snapshot().Dataset(dataset.InfoHash); !found || dataset.TorrentAvailable {
		t.Fatalf("corrupt unchanged-size torrent reported available: %+v", dataset)
	}
	if err := os.WriteFile(torrentPath, original, 0o644); err != nil {
		t.Fatalf("restore torrent: %v", err)
	}
	if err := os.Chtimes(torrentPath, fixedModTime, fixedModTime); err != nil {
		t.Fatalf("set restored torrent time: %v", err)
	}
	if err := publishedStore.Refresh(ctx); err != nil {
		t.Fatalf("refresh restored torrent: %v", err)
	}
	if dataset, found := publishedStore.Snapshot().Dataset(dataset.InfoHash); !found || !dataset.TorrentAvailable {
		t.Fatalf("restored torrent not available: %+v", dataset)
	}

	time.Sleep(10 * time.Millisecond)
	if err := os.WriteFile(torrentPath, make([]byte, len(original)), 0o644); err != nil {
		t.Fatalf("write same-length corrupt torrent: %v", err)
	}
	if err := os.Chtimes(torrentPath, fixedModTime, fixedModTime); err != nil {
		t.Fatalf("preserve corrupt torrent time: %v", err)
	}
	if err := publishedStore.Refresh(ctx); err != nil {
		t.Fatalf("refresh same-length corrupt torrent: %v", err)
	}
	if dataset, found := publishedStore.Snapshot().Dataset(dataset.InfoHash); !found || dataset.TorrentAvailable {
		t.Fatalf("same-length corrupt torrent with preserved mtime reported available: %+v", dataset)
	}
}
