package cfapi

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCancelOverlaps(t *testing.T) {
	tests := []struct {
		name         string
		jobOffset    int64
		jobLength    int64
		cancelOffset int64
		cancelLength int64
		want         bool
	}{
		{name: "exact match", jobOffset: 100, jobLength: 50, cancelOffset: 100, cancelLength: 50, want: true},
		{name: "partial overlap start", jobOffset: 100, jobLength: 50, cancelOffset: 80, cancelLength: 30, want: true},
		{name: "partial overlap end", jobOffset: 100, jobLength: 50, cancelOffset: 140, cancelLength: 30, want: true},
		{name: "cancel inside job", jobOffset: 100, jobLength: 50, cancelOffset: 110, cancelLength: 10, want: true},
		{name: "job inside cancel", jobOffset: 100, jobLength: 50, cancelOffset: 0, cancelLength: 500, want: true},
		{name: "adjacent before", jobOffset: 100, jobLength: 50, cancelOffset: 50, cancelLength: 50, want: false},
		{name: "adjacent after", jobOffset: 100, jobLength: 50, cancelOffset: 150, cancelLength: 50, want: false},
		{name: "to eof overlaps", jobOffset: 100, jobLength: 50, cancelOffset: 120, cancelLength: -1, want: true},
		{name: "to eof after job", jobOffset: 100, jobLength: 50, cancelOffset: 150, cancelLength: -1, want: false},
		{name: "zero cancel length", jobOffset: 100, jobLength: 50, cancelOffset: 100, cancelLength: 0, want: false},
		{name: "zero job length", jobOffset: 100, jobLength: 0, cancelOffset: 0, cancelLength: 500, want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, CancelOverlaps(tc.jobOffset, tc.jobLength, tc.cancelOffset, tc.cancelLength))
		})
	}
}
