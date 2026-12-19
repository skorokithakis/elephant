package torrentmeta

import (
	"strings"
	"testing"

	"github.com/anacrolix/torrent/metainfo"
)

func TestParseTorrentRejectsOversizedData(t *testing.T) {
	if _, _, err := ParseTorrent(make([]byte, MaxTorrentBytes+1), strings.Repeat("0", 40), "coll-000001"); err == nil {
		t.Fatal("oversized torrent data accepted")
	}
}

func TestTorrentDecodingBoundsTruncatedStringLengths(t *testing.T) {
	if _, err := DecodeMetaInfo([]byte("d7:comment100000000:")); err == nil || !strings.Contains(err.Error(), "exceeds limit") {
		t.Fatalf("outer decode error = %v, want string length limit rejection", err)
	}
	metaInfo := &metainfo.MetaInfo{InfoBytes: []byte("d4:name100000000:")}
	if _, err := DecodeInfo(metaInfo); err == nil || !strings.Contains(err.Error(), "exceeds limit") {
		t.Fatalf("inner decode error = %v, want string length limit rejection", err)
	}
}

func TestTorrentDecodingBoundsNesting(t *testing.T) {
	nested := []byte("d7:comment" + strings.Repeat("l", maxTorrentNesting+2) + strings.Repeat("e", maxTorrentNesting+2) + "e")
	if _, err := DecodeMetaInfo(nested); err == nil || !strings.Contains(err.Error(), "nesting") {
		t.Fatalf("outer decode error = %v, want nesting limit rejection", err)
	}
	metaInfo := &metainfo.MetaInfo{InfoBytes: nested}
	if _, err := DecodeInfo(metaInfo); err == nil || !strings.Contains(err.Error(), "nesting") {
		t.Fatalf("inner decode error = %v, want nesting limit rejection", err)
	}
}

func TestTorrentDecodingRejectsV2FieldsBeforeTypedDecoding(t *testing.T) {
	deepValue := strings.Repeat("l", maxTorrentNesting+2)
	if _, err := DecodeInfo(&metainfo.MetaInfo{InfoBytes: []byte("d9:file tree" + deepValue)}); err == nil || !strings.Contains(err.Error(), "file tree") {
		t.Fatalf("file tree error = %v, want early rejection", err)
	}
	if _, err := DecodeInfo(&metainfo.MetaInfo{InfoBytes: []byte("d12:meta versioni2ee")}); err == nil || !strings.Contains(err.Error(), "BitTorrent v1") {
		t.Fatalf("meta version error = %v, want early rejection", err)
	}
	if _, err := DecodeMetaInfo([]byte("d12:piece layersde")); err == nil || !strings.Contains(err.Error(), "piece layers") {
		t.Fatalf("piece layers error = %v, want early rejection", err)
	}
	listWrappedPieceLayers := []byte("l" + "d12:piece layersde" + "e" + "e")
	if _, err := DecodeMetaInfo(listWrappedPieceLayers); err == nil || !strings.Contains(err.Error(), "dictionary") {
		t.Fatalf("list-wrapped piece layers error = %v, want dictionary root rejection", err)
	}
	listWrappedFileTree := []byte("l" + "d9:file treede" + "e" + "e")
	if _, err := DecodeInfo(&metainfo.MetaInfo{InfoBytes: listWrappedFileTree}); err == nil || !strings.Contains(err.Error(), "dictionary") {
		t.Fatalf("list-wrapped file tree error = %v, want dictionary root rejection", err)
	}
	listWrappedMetaVersion := []byte("l" + "d12:meta versioni2e" + "e" + "e")
	if _, err := DecodeInfo(&metainfo.MetaInfo{InfoBytes: listWrappedMetaVersion}); err == nil || !strings.Contains(err.Error(), "dictionary") {
		t.Fatalf("list-wrapped meta version error = %v, want dictionary root rejection", err)
	}
}
