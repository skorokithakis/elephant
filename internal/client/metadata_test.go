package client

import (
	"strings"
	"testing"

	"github.com/anacrolix/torrent/metainfo"
)

func TestParseIndexValidatesLayout(t *testing.T) {
	first := strings.Repeat("a", 40)
	second := strings.Repeat("b", 40)
	valid := []byte(first + " alpha-000001\n" + second + " beta-000002\n")
	datasets, err := parseIndex(valid)
	if err != nil {
		t.Fatalf("parse valid index: %v", err)
	}
	if datasets[first] != "alpha-000001" || datasets[second] != "beta-000002" {
		t.Fatalf("parsed index = %v", datasets)
	}
	empty, err := parseIndex(nil)
	if err != nil || len(empty) != 0 {
		t.Fatalf("parse empty index = %v, %v", empty, err)
	}

	cases := []struct {
		name string
		data []byte
	}{
		{name: "missing final newline", data: []byte(first + " alpha-000001")},
		{name: "blank line", data: []byte(first + " alpha-000001\n\n")},
		{name: "uppercase hash", data: []byte(strings.Repeat("A", 40) + " alpha-000001\n")},
		{name: "short hash", data: []byte(strings.Repeat("a", 39) + " alpha-000001\n")},
		{name: "missing name", data: []byte(first + " \n")},
		{name: "traversal name", data: []byte(first + " ../escape\n")},
		{name: "slash name", data: []byte(first + " a/b\n")},
		{name: "leading dash name", data: []byte(first + " -bad\n")},
		{name: "unsorted", data: []byte(second + " beta-000002\n" + first + " alpha-000001\n")},
		{name: "duplicate", data: []byte(first + " alpha-000001\n" + first + " alpha-000002\n")},
		{name: "extra space", data: []byte(first + " alpha 000001\n")},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if _, err := parseIndex(testCase.data); err == nil {
				t.Fatal("invalid index accepted")
			}
		})
	}
}

func TestValidateTorrentRejectsUnsafeMetadata(t *testing.T) {
	validData, validHash := validDatasetTorrent(t, "coll-000001", "content")
	if err := validateTorrent(validData, validHash, "coll-000001"); err != nil {
		t.Fatalf("valid torrent rejected: %v", err)
	}
	if err := validateTorrent(validData, strings.Repeat("0", 40), "coll-000001"); err == nil {
		t.Fatal("wrong expected info hash accepted")
	}
	if err := validateTorrent(validData, validHash, "coll-000002"); err == nil {
		t.Fatal("wrong expected name accepted")
	}

	hash := strings.Repeat("a", 64)
	contentFiles := []testTorrentFile{
		{path: []string{hash[:2], hash}, content: "content"},
		{path: []string{"manifest"}, content: hash + "  example.txt\n"},
	}
	cases := []struct {
		name  string
		build func(*testing.T) ([]byte, string)
	}{
		{
			name: "bit torrent v2",
			build: func(t *testing.T) ([]byte, string) {
				return buildTestTorrent(t, "coll-000001", contentFiles, func(info *metainfo.Info) {
					info.MetaVersion = 2
				}, nil)
			},
		},
		{
			name: "single file torrent",
			build: func(t *testing.T) ([]byte, string) {
				return buildTestTorrent(t, "coll-000001", contentFiles, func(info *metainfo.Info) {
					info.Files = nil
					info.Length = 10
				}, nil)
			},
		},
		{
			name: "path traversal",
			build: func(t *testing.T) ([]byte, string) {
				return buildTestTorrent(t, "coll-000001", []testTorrentFile{
					{path: []string{"..", "escape"}, content: "bad"},
					{path: []string{"manifest"}, content: "bad\n"},
				}, nil, nil)
			},
		},
		{
			name: "mismatched hash directory",
			build: func(t *testing.T) ([]byte, string) {
				return buildTestTorrent(t, "coll-000001", []testTorrentFile{
					{path: []string{"bb", hash}, content: "content"},
					{path: []string{"manifest"}, content: hash + "  example.txt\n"},
				}, nil, nil)
			},
		},
		{
			name: "missing manifest",
			build: func(t *testing.T) ([]byte, string) {
				return buildTestTorrent(t, "coll-000001", contentFiles[:1], nil, nil)
			},
		},
		{
			name: "duplicate manifest",
			build: func(t *testing.T) ([]byte, string) {
				files := append(append([]testTorrentFile(nil), contentFiles...), testTorrentFile{
					path:    []string{"manifest"},
					content: "duplicate\n",
				})
				return buildTestTorrent(t, "coll-000001", files, nil, nil)
			},
		},
		{
			name: "negative length",
			build: func(t *testing.T) ([]byte, string) {
				return buildTestTorrent(t, "coll-000001", contentFiles, func(info *metainfo.Info) {
					info.Files[0].Length = -1
				}, nil)
			},
		},
		{
			name: "bad piece hashes",
			build: func(t *testing.T) ([]byte, string) {
				return buildTestTorrent(t, "coll-000001", contentFiles, func(info *metainfo.Info) {
					info.Pieces = info.Pieces[:len(info.Pieces)-1]
				}, nil)
			},
		},
		{
			name: "web seeds",
			build: func(t *testing.T) ([]byte, string) {
				return buildTestTorrent(t, "coll-000001", contentFiles, nil, func(metaInfo *metainfo.MetaInfo) {
					metaInfo.UrlList = []string{"https://webseed.example/content"}
				})
			},
		},
		{
			name: "embedded nodes",
			build: func(t *testing.T) ([]byte, string) {
				return buildTestTorrent(t, "coll-000001", contentFiles, nil, func(metaInfo *metainfo.MetaInfo) {
					metaInfo.Nodes = []metainfo.Node{"192.0.2.1:6881"}
				})
			},
		},
		{
			name: "tracker list",
			build: func(t *testing.T) ([]byte, string) {
				return buildTestTorrent(t, "coll-000001", contentFiles, nil, func(metaInfo *metainfo.MetaInfo) {
					metaInfo.AnnounceList = metainfo.AnnounceList{{"https://tracker.example/announce"}}
				})
			},
		},
		{
			name: "missing tracker",
			build: func(t *testing.T) ([]byte, string) {
				return buildTestTorrent(t, "coll-000001", contentFiles, nil, func(metaInfo *metainfo.MetaInfo) {
					metaInfo.Announce = ""
				})
			},
		},
		{
			name: "unsupported tracker scheme",
			build: func(t *testing.T) ([]byte, string) {
				return buildTestTorrent(t, "coll-000001", contentFiles, nil, func(metaInfo *metainfo.MetaInfo) {
					metaInfo.Announce = "file:///tmp/tracker"
				})
			},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			data, infoHash := testCase.build(t)
			if err := validateTorrent(data, infoHash, "coll-000001"); err == nil {
				t.Fatal("invalid torrent accepted")
			}
		})
	}
}
