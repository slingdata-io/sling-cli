package iop

import (
	"strings"
	"testing"

	"github.com/spf13/cast"
	"github.com/stretchr/testify/require"
)

func TestJSONFlattenedSelectOrder(t *testing.T) {
	ds := NewDatastream(nil)
	ds.Sp.Config.Flatten = 0
	ds.Sp.Config.Select = []string{"customer__id", "created_at"}

	require.NoError(t, ds.ConsumeJsonReader(strings.NewReader(
		`[{"created_at":"2026-01-01","customer":{"id":1}}]`,
	)))
	data, err := ds.Collect(0)
	require.NoError(t, err)
	require.Equal(t, []string{"customer__id", "created_at"}, data.Columns.Names())
	require.Len(t, data.Rows, 1)
}

func TestJSONLargeIntegersKeepPrecision(t *testing.T) {
	ds := NewDatastream(nil)

	require.NoError(t, ds.ConsumeJsonReader(strings.NewReader(
		`[{"id": 7, "v": 1.5}, {"id": 1152921504606846977, "v": 2}, {"id": 123456789012345678901234, "v": 3}]`,
	)))
	data, err := ds.Collect(0)
	require.NoError(t, err)
	require.Len(t, data.Rows, 3)

	idIdx := data.Columns.GetColumn("id").Position - 1
	require.Equal(t, "7", cast.ToString(data.Rows[0][idIdx]))
	require.Equal(t, "1152921504606846977", cast.ToString(data.Rows[1][idIdx]))
	require.Equal(t, "123456789012345678901234", cast.ToString(data.Rows[2][idIdx]))
}
