package fuseplat

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestRangeSetOperations(t *testing.T) {
	var rs RangeSet
	assert.True(t, rs.IsFull(0))
	assert.False(t, rs.IsFull(100))
	assert.Equal(t, []ByteRange{{Offset: 0, Length: 100}}, rs.Missing(0, 100))

	rs.Add(10, 20) // [10, 30)
	rs.Add(50, 10) // [50, 60)
	assert.Equal(t, int64(30), rs.TotalBytes())
	assert.True(t, rs.Contains(10, 20))
	assert.True(t, rs.Contains(15, 10))
	assert.False(t, rs.Contains(25, 10))
	assert.Equal(t, []ByteRange{
		{Offset: 0, Length: 10},
		{Offset: 30, Length: 20},
		{Offset: 60, Length: 40},
	}, rs.Missing(0, 100))

	// Adjacent merge: [30, 50) connects [10, 30) and [50, 60).
	rs.Add(30, 20)
	assert.Equal(t, RangeSet{{Offset: 10, Length: 50}}, rs)
	assert.True(t, rs.Contains(10, 50))

	// Overlapping extension covering start and end.
	rs.Add(0, 15)
	rs.Add(55, 45)
	assert.Equal(t, RangeSet{{Offset: 0, Length: 100}}, rs)
	assert.True(t, rs.IsFull(100))
	assert.Empty(t, rs.Missing(0, 100))

	// Truncate shrinks and drops trailing ranges.
	rs.Truncate(42)
	assert.Equal(t, RangeSet{{Offset: 0, Length: 42}}, rs)
	assert.Equal(t, int64(42), rs.TotalBytes())

	rs.Truncate(0)
	assert.Empty(t, rs)
}

func TestAlignChunk(t *testing.T) {
	assert.Equal(t, ByteRange{Offset: 0, Length: 4096}, AlignChunk(10, 20, 4096, 10000))
	assert.Equal(t, ByteRange{Offset: 4096, Length: 4096}, AlignChunk(4096, 100, 4096, 10000))
	assert.Equal(t, ByteRange{Offset: 8192, Length: 1808}, AlignChunk(9000, 500, 4096, 10000))
	assert.Equal(t, ByteRange{Offset: 0, Length: 8192}, AlignChunk(4000, 200, 4096, 10000))
}
