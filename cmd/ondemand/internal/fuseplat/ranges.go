// Package fuseplat implements a Linux FUSE on-demand filesystem platform for rclone ondemand.
package fuseplat

import (
	"encoding/json"

	"github.com/rclone/rclone/lib/ranges"
)

// rangesContains reports whether every byte in [offset, offset+length) is present in rs.
func rangesContains(rs ranges.Ranges, offset, length int64) bool {
	if length <= 0 {
		return true
	}
	if offset < 0 {
		return false
	}
	return rs.Present(ranges.Range{Pos: offset, Size: length})
}

// rangesIsFull reports whether every byte in [0, size) is materialized in rs.
func rangesIsFull(rs ranges.Ranges, size int64) bool {
	if size <= 0 {
		return true
	}
	return rs.Present(ranges.Range{Pos: 0, Size: size})
}

// rangesMissing returns the uncovered sub-intervals within [offset, offset+length).
func rangesMissing(rs ranges.Ranges, offset, length int64) []ranges.Range {
	if length <= 0 || offset < 0 {
		return nil
	}
	var missing []ranges.Range
	for _, fr := range rs.FindAll(ranges.Range{Pos: offset, Size: length}) {
		if !fr.Present {
			missing = append(missing, fr.R)
		}
	}
	return missing
}

// rangesTruncate discards any bytes in rs at or beyond size.
func rangesTruncate(rs ranges.Ranges, size int64) ranges.Ranges {
	if size <= 0 {
		return nil
	}
	return rs.Intersection(ranges.Range{Pos: 0, Size: size})
}

// alignChunk expands [offset, offset+length) outward to chunkSize boundaries, clamped to [0, fileSize).
func alignChunk(offset, length, chunkSize, fileSize int64) ranges.Range {
	if fileSize <= 0 || length <= 0 || offset >= fileSize {
		return ranges.Range{}
	}
	if offset < 0 {
		offset = 0
	}
	end := min(offset+length, fileSize)
	if chunkSize <= 0 {
		return ranges.Range{Pos: offset, Size: end - offset}
	}
	alignedStart := (offset / chunkSize) * chunkSize
	alignedEnd := ((end + chunkSize - 1) / chunkSize) * chunkSize
	if alignedEnd > fileSize {
		alignedEnd = fileSize
	}
	return ranges.Range{Pos: alignedStart, Size: alignedEnd - alignedStart}
}

// unmarshalRanges decodes JSON-encoded ranges into a coalesced ranges.Ranges slice.
func unmarshalRanges(raw []byte) (ranges.Ranges, error) {
	var entries []struct {
		Pos    int64 `json:"Pos"`
		Size   int64 `json:"Size"`
		Offset int64 `json:"o"`
		Length int64 `json:"l"`
	}
	if err := json.Unmarshal(raw, &entries); err != nil {
		return nil, err
	}
	if len(entries) == 0 {
		return nil, nil
	}
	rs := make(ranges.Ranges, 0, len(entries))
	for _, e := range entries {
		pos, size := e.Pos, e.Size
		if size == 0 && e.Length > 0 {
			pos, size = e.Offset, e.Length
		}
		if pos >= 0 && size > 0 {
			rs.Insert(ranges.Range{Pos: pos, Size: size})
		}
	}
	return rs, nil
}
