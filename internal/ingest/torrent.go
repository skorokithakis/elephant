package ingest

import (
	"fmt"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
)

const pieceLength int64 = 4 << 20

func buildMetaInfo(datasetDir, datasetName, trackerURL string) (metainfo.MetaInfo, string, error) {
	info := metainfo.Info{PieceLength: pieceLength}
	if err := info.BuildFromFilePath(datasetDir); err != nil {
		return metainfo.MetaInfo{}, "", fmt.Errorf("build torrent info: %w", err)
	}
	info.Name = datasetName
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		return metainfo.MetaInfo{}, "", fmt.Errorf("encode torrent info: %w", err)
	}
	metaInfo := metainfo.MetaInfo{
		Announce:  trackerURL,
		CreatedBy: "elephant",
		InfoBytes: infoBytes,
	}
	return metaInfo, metaInfo.HashInfoBytes().HexString(), nil
}
