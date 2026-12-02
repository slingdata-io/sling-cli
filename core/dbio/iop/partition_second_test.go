package iop

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestExtractSecondPartitionTimeValue(t *testing.T) {
	for _, tt := range []struct {
		name   string
		mask   string
		path   string
		second int
	}{
		{"time template", "data/{YYYY}/{MM}/{DD}/{HH}-{mm}-{ss}", "data/2026/12/02/08-07-09", 9},
		{"partition template", "data/{YYYY}/{MM}/{DD}/{HH}/{mm}/{part_second}", "data/2026/12/02/08/07/created_second=09", 9},
		{"minute precision", "data/{YYYY}/{MM}/{DD}/{HH}-{mm}", "data/2026/12/02/08-07", 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.True(t, MatchedPartitionMask(tt.mask, tt.path))
			got, err := ExtractPartitionTimeValue(tt.mask, tt.path)
			require.NoError(t, err)
			require.Equal(t, time.Date(2026, time.December, 2, 8, 7, tt.second, 0, time.UTC), got)
		})
	}
}
