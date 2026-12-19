package torrentmeta

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strings"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
)

const (
	MaxTorrentBytes       int64 = 4 << 20
	MaxTorrentFiles             = 100_000
	MaxTorrentPieceLength int64 = 1 << 30
	MaxDatasetNameBytes         = 255
)

func ValidInfoHash(infoHash string) bool {
	return ValidLowerHex(infoHash, 40)
}

func ValidSHA256(value string) bool {
	return ValidLowerHex(value, 64)
}

func ValidLowerHex(value string, expectedLength int) bool {
	if len(value) != expectedLength {
		return false
	}
	for index := 0; index < len(value); index++ {
		character := value[index]
		if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
			return false
		}
	}
	return true
}

func ValidDatasetName(name string) bool {
	if name == "" || len(name) > MaxDatasetNameBytes || name == "." || name == ".." {
		return false
	}
	if !isASCIIAlphanumeric(name[0]) {
		return false
	}
	for index := 1; index < len(name); index++ {
		character := name[index]
		if !isASCIIAlphanumeric(character) && character != '-' && character != '_' && character != '.' {
			return false
		}
	}
	return true
}

func isASCIIAlphanumeric(character byte) bool {
	return (character >= 'a' && character <= 'z') ||
		(character >= 'A' && character <= 'Z') ||
		(character >= '0' && character <= '9')
}

func ValidateTorrent(data []byte, expectedInfoHash, expectedName string) error {
	_, _, err := ParseTorrent(data, expectedInfoHash, expectedName)
	return err
}

func ParseTorrentInfo(data []byte, expectedInfoHash, expectedName string) (metainfo.Info, error) {
	info, _, err := ParseTorrent(data, expectedInfoHash, expectedName)
	return info, err
}

// DecodeMetaInfo decodes outer torrent metadata with bounded string allocations.
func DecodeMetaInfo(data []byte) (*metainfo.MetaInfo, error) {
	if int64(len(data)) > MaxTorrentBytes {
		return nil, fmt.Errorf("torrent is larger than %d bytes", MaxTorrentBytes)
	}
	if err := scanBencode(data, func(key []byte) error {
		if bytes.Equal(key, []byte("piece layers")) {
			return errors.New("torrent piece layers are not supported")
		}
		return nil
	}); err != nil {
		return nil, err
	}
	var metaInfo metainfo.MetaInfo
	decoder := bencode.NewDecoder(bytes.NewReader(data))
	decoder.MaxStrLen = MaxTorrentBytes
	if err := decoder.Decode(&metaInfo); err != nil {
		return nil, err
	}
	if err := decoder.ReadEOF(); err != nil {
		return nil, fmt.Errorf("error after decoding metainfo: %w", err)
	}
	return &metaInfo, nil
}

// DecodeInfo decodes inner torrent info with bounded string allocations.
func DecodeInfo(metaInfo *metainfo.MetaInfo) (metainfo.Info, error) {
	if metaInfo == nil {
		return metainfo.Info{}, errors.New("torrent metadata is missing")
	}
	if int64(len(metaInfo.InfoBytes)) > MaxTorrentBytes {
		return metainfo.Info{}, fmt.Errorf("torrent info is larger than %d bytes", MaxTorrentBytes)
	}
	if err := scanBencode(metaInfo.InfoBytes, func(key []byte) error {
		switch {
		case bytes.Equal(key, []byte("file tree")):
			return errors.New("torrent file tree is not supported")
		case bytes.Equal(key, []byte("meta version")):
			return errors.New("torrent is not BitTorrent v1")
		}
		return nil
	}); err != nil {
		return metainfo.Info{}, err
	}
	var info metainfo.Info
	decoder := bencode.NewDecoder(bytes.NewReader(metaInfo.InfoBytes))
	decoder.MaxStrLen = MaxTorrentBytes
	if err := decoder.Decode(&info); err != nil {
		return metainfo.Info{}, err
	}
	if err := decoder.ReadEOF(); err != nil {
		return metainfo.Info{}, fmt.Errorf("error after decoding torrent info: %w", err)
	}
	return info, nil
}

func ParseTorrent(data []byte, expectedInfoHash, expectedName string) (metainfo.Info, *metainfo.MetaInfo, error) {
	metaInfo, err := DecodeMetaInfo(data)
	if err != nil {
		return metainfo.Info{}, nil, fmt.Errorf("parse torrent: %w", err)
	}
	if len(metaInfo.InfoBytes) == 0 {
		return metainfo.Info{}, nil, errors.New("torrent has no info dictionary")
	}
	if metaInfo.HashInfoBytes().HexString() != expectedInfoHash {
		return metainfo.Info{}, nil, errors.New("torrent info hash does not match the dataset")
	}
	if len(metaInfo.UrlList) != 0 {
		return metainfo.Info{}, nil, errors.New("torrent web seeds are not supported")
	}
	if len(metaInfo.Nodes) != 0 {
		return metainfo.Info{}, nil, errors.New("torrent embedded DHT nodes are not supported")
	}
	if len(metaInfo.AnnounceList) != 0 {
		return metainfo.Info{}, nil, errors.New("torrent tracker lists are not supported")
	}
	if err := ValidateTrackerURL(metaInfo.Announce); err != nil {
		return metainfo.Info{}, nil, err
	}
	info, err := DecodeInfo(metaInfo)
	if err != nil {
		return metainfo.Info{}, nil, fmt.Errorf("decode torrent info: %w", err)
	}
	if !info.HasV1() || info.HasV2() {
		return metainfo.Info{}, nil, errors.New("torrent is not BitTorrent v1")
	}
	if len(info.Files) == 0 {
		return metainfo.Info{}, nil, errors.New("torrent is not a multi-file dataset")
	}
	if info.BestName() != expectedName || !ValidDatasetName(info.BestName()) {
		return metainfo.Info{}, nil, errors.New("torrent name does not match the index")
	}
	if info.PieceLength <= 0 || info.PieceLength > MaxTorrentPieceLength {
		return metainfo.Info{}, nil, errors.New("torrent has an invalid piece length")
	}
	if len(info.Files) > MaxTorrentFiles {
		return metainfo.Info{}, nil, fmt.Errorf("torrent has %d files, more than %d", len(info.Files), MaxTorrentFiles)
	}
	if len(info.Pieces) == 0 || len(info.Pieces)%20 != 0 {
		return metainfo.Info{}, nil, errors.New("torrent has invalid piece hashes")
	}
	paths := make(map[string]struct{}, len(info.Files))
	manifestFound := false
	var totalLength int64
	for fileIndex, fileInfo := range info.Files {
		if fileInfo.Length < 0 {
			return metainfo.Info{}, nil, fmt.Errorf("torrent file %d has a negative length", fileIndex)
		}
		if totalLength > math.MaxInt64-fileInfo.Length {
			return metainfo.Info{}, nil, errors.New("torrent total length overflows")
		}
		totalLength += fileInfo.Length
		relativePath, err := ValidatedRelativePath(fileInfo.BestPath())
		if err != nil {
			return metainfo.Info{}, nil, fmt.Errorf("torrent file %d has an unsafe path", fileIndex)
		}
		if relativePath == "manifest" {
			if manifestFound {
				return metainfo.Info{}, nil, errors.New("torrent has duplicate manifest")
			}
			manifestFound = true
		}
		if _, duplicate := paths[relativePath]; duplicate {
			return metainfo.Info{}, nil, fmt.Errorf("torrent has duplicate path %s", relativePath)
		}
		paths[relativePath] = struct{}{}
	}
	if !manifestFound {
		return metainfo.Info{}, nil, errors.New("torrent has no manifest")
	}
	expectedPieces := int64(0)
	if totalLength > 0 {
		expectedPieces = (totalLength-1)/info.PieceLength + 1
	}
	if expectedPieces > int64(MaxTorrentBytes/20) {
		return metainfo.Info{}, nil, errors.New("torrent has too many pieces")
	}
	if int64(len(info.Pieces)) != expectedPieces*20 {
		return metainfo.Info{}, nil, errors.New("torrent piece hash count does not match its length")
	}
	return info, metaInfo, nil
}

func ValidatedRelativePath(pathParts []string) (string, error) {
	switch {
	case len(pathParts) == 1 && pathParts[0] == "manifest":
		return "manifest", nil
	case len(pathParts) == 2 && ValidSHA256(pathParts[1]) && pathParts[0] == pathParts[1][:2]:
		return pathParts[0] + "/" + pathParts[1], nil
	default:
		return "", errors.New("unsafe torrent path")
	}
}

func ValidateTrackerURL(raw string) error {
	if raw == "" {
		return errors.New("torrent has no tracker")
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || parsed.User != nil {
		return errors.New("torrent has an invalid tracker URL")
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https", "udp":
		return nil
	default:
		return errors.New("torrent tracker URL uses an unsupported scheme")
	}
}
