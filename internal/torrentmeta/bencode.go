package torrentmeta

import (
	"bytes"
	"errors"
	"fmt"
)

const maxTorrentNesting = 64

func scanBencode(data []byte, rejectTopLevelKey func([]byte) error) error {
	if len(data) == 0 {
		return errors.New("torrent data is empty")
	}
	if data[0] != 'd' {
		return errors.New("torrent root must be a dictionary")
	}
	end, err := scanTopLevelDict(data, rejectTopLevelKey)
	if err != nil {
		return err
	}
	if end != len(data) {
		return errors.New("torrent has trailing data")
	}
	return nil
}

func scanTopLevelDict(data []byte, rejectTopLevelKey func([]byte) error) (int, error) {
	position := 1
	for {
		if position >= len(data) {
			return 0, errors.New("unexpected end of torrent data")
		}
		if data[position] == 'e' {
			return position + 1, nil
		}
		key, next, err := scanByteString(data, position)
		if err != nil {
			return 0, err
		}
		if rejectTopLevelKey != nil {
			if err := rejectTopLevelKey(key); err != nil {
				return 0, err
			}
		}
		next, err = scanValue(data, next, 2)
		if err != nil {
			return 0, err
		}
		position = next
	}
}

func scanValue(data []byte, offset, depth int) (int, error) {
	if depth > maxTorrentNesting {
		return 0, fmt.Errorf("torrent nesting exceeds limit %d", maxTorrentNesting)
	}
	if offset >= len(data) {
		return 0, errors.New("unexpected end of torrent data")
	}
	switch data[offset] {
	case 'i':
		end := bytes.IndexByte(data[offset+1:], 'e')
		if end < 0 {
			return 0, errors.New("unterminated torrent integer")
		}
		if end == 0 {
			return 0, errors.New("empty torrent integer")
		}
		return offset + 1 + end + 1, nil
	case 'l':
		position := offset + 1
		for {
			if position >= len(data) {
				return 0, errors.New("unexpected end of torrent data")
			}
			if data[position] == 'e' {
				return position + 1, nil
			}
			next, err := scanValue(data, position, depth+1)
			if err != nil {
				return 0, err
			}
			position = next
		}
	case 'd':
		position := offset + 1
		for {
			if position >= len(data) {
				return 0, errors.New("unexpected end of torrent data")
			}
			if data[position] == 'e' {
				return position + 1, nil
			}
			_, next, err := scanByteString(data, position)
			if err != nil {
				return 0, err
			}
			next, err = scanValue(data, next, depth+1)
			if err != nil {
				return 0, err
			}
			position = next
		}
	default:
		_, next, err := scanByteString(data, offset)
		return next, err
	}
}

func scanByteString(data []byte, offset int) ([]byte, int, error) {
	if offset >= len(data) || data[offset] < '0' || data[offset] > '9' {
		return nil, 0, errors.New("expected torrent string")
	}
	position := offset
	var length int64
	for position < len(data) && data[position] != ':' {
		digit := data[position]
		if digit < '0' || digit > '9' {
			return nil, 0, errors.New("invalid torrent string length")
		}
		value := int64(digit - '0')
		if length > (MaxTorrentBytes-value)/10 {
			return nil, 0, fmt.Errorf("torrent string length exceeds limit %d", MaxTorrentBytes)
		}
		length = length*10 + value
		position++
	}
	if position >= len(data) {
		return nil, 0, errors.New("unterminated torrent string length")
	}
	start := position + 1
	if length > int64(len(data)-start) {
		return nil, 0, errors.New("unexpected end of torrent string")
	}
	end := start + int(length)
	return data[start:end], end, nil
}
