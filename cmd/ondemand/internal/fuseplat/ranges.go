// Package fuseplat implements a Linux FUSE on-demand filesystem platform for rclone ondemand.
package fuseplat

// ByteRange represents a half-open byte interval [Offset, Offset+Length).
type ByteRange struct {
	Offset int64 `json:"o"`
	Length int64 `json:"l"`
}

// End returns the exclusive end offset of the range.
func (b ByteRange) End() int64 {
	return b.Offset + b.Length
}

// RangeSet maintains a sorted, non-overlapping, non-adjacent set of materialized byte ranges.
type RangeSet []ByteRange

// Add inserts [offset, offset+length) into the set and coalesces overlapping or adjacent ranges.
func (r *RangeSet) Add(offset, length int64) {
	if length <= 0 || offset < 0 {
		return
	}
	start := offset
	end := offset + length
	cur := *r

	out := make(RangeSet, 0, len(cur)+1)
	inserted := false
	for _, existing := range cur {
		if existing.End() < start {
			out = append(out, existing)
			continue
		}
		if existing.Offset > end {
			if !inserted {
				out = append(out, ByteRange{Offset: start, Length: end - start})
				inserted = true
			}
			out = append(out, existing)
			continue
		}
		if existing.Offset < start {
			start = existing.Offset
		}
		if existing.End() > end {
			end = existing.End()
		}
	}
	if !inserted {
		out = append(out, ByteRange{Offset: start, Length: end - start})
	}
	*r = out
}

// Contains reports whether every byte in [offset, offset+length) is present in the set.
func (r RangeSet) Contains(offset, length int64) bool {
	if length <= 0 {
		return true
	}
	if offset < 0 {
		return false
	}
	end := offset + length
	for _, existing := range r {
		if existing.Offset > offset {
			return false
		}
		if existing.End() >= end {
			return true
		}
	}
	return false
}

// Missing returns the uncovered sub-intervals within [offset, offset+length).
func (r RangeSet) Missing(offset, length int64) []ByteRange {
	if length <= 0 || offset < 0 {
		return nil
	}
	cur := offset
	end := offset + length
	var missing []ByteRange
	for _, existing := range r {
		if existing.End() <= cur {
			continue
		}
		if existing.Offset >= end {
			break
		}
		if existing.Offset > cur {
			missing = append(missing, ByteRange{Offset: cur, Length: existing.Offset - cur})
		}
		if existing.End() > cur {
			cur = existing.End()
		}
		if cur >= end {
			break
		}
	}
	if cur < end {
		missing = append(missing, ByteRange{Offset: cur, Length: end - cur})
	}
	return missing
}

// Truncate discards any bytes at or beyond size.
func (r *RangeSet) Truncate(size int64) {
	if size <= 0 {
		*r = nil
		return
	}
	cur := *r
	out := make(RangeSet, 0, len(cur))
	for _, existing := range cur {
		if existing.Offset >= size {
			break
		}
		if existing.End() > size {
			existing.Length = size - existing.Offset
		}
		if existing.Length > 0 {
			out = append(out, existing)
		}
	}
	*r = out
}

// TotalBytes returns the total number of materialized bytes across all ranges.
func (r RangeSet) TotalBytes() int64 {
	var total int64
	for _, existing := range r {
		total += existing.Length
	}
	return total
}

// IsFull reports whether every byte in [0, size) is materialized.
func (r RangeSet) IsFull(size int64) bool {
	if size <= 0 {
		return true
	}
	return r.Contains(0, size)
}

// AlignChunk expands [offset, offset+length) outward to chunkSize boundaries, clamped to [0, fileSize).
func AlignChunk(offset, length, chunkSize, fileSize int64) ByteRange {
	if fileSize <= 0 || length <= 0 || offset >= fileSize {
		return ByteRange{}
	}
	if offset < 0 {
		offset = 0
	}
	end := min(offset+length, fileSize)
	if chunkSize <= 0 {
		return ByteRange{Offset: offset, Length: end - offset}
	}
	alignedStart := (offset / chunkSize) * chunkSize
	alignedEnd := ((end + chunkSize - 1) / chunkSize) * chunkSize
	if alignedEnd > fileSize {
		alignedEnd = fileSize
	}
	return ByteRange{Offset: alignedStart, Length: alignedEnd - alignedStart}
}
