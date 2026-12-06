package iop

import (
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/flarco/g/json"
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

func TestJSONNumberTypes(t *testing.T) {
	type result struct {
		colType ColumnType
		values  []string
	}
	collect := func(t *testing.T, input string, setup func(ds *Datastream)) result {
		ds := NewDatastream(nil)
		if setup != nil {
			setup(ds)
		}
		require.NoError(t, ds.ConsumeJsonReader(strings.NewReader(input)))
		data, err := ds.Collect(0)
		require.NoError(t, err)
		col := data.Columns[0]
		res := result{colType: col.Type}
		for _, row := range data.Rows {
			res.values = append(res.values, cast.ToString(row[col.Position-1]))
		}
		return res
	}

	// Columns without big integers keep the types of before.
	res := collect(t, "{\"a\":1}\n{\"a\":2}\n{\"a\":-3}", nil)
	require.Equal(t, DecimalType, res.colType)
	require.Equal(t, []string{"1", "2", "-3"}, res.values)

	res = collect(t, "{\"a\":1.5}\n{\"a\":0.1234567890123456789}\n{\"a\":3}", nil)
	require.Equal(t, DecimalType, res.colType)
	require.Equal(t, []string{"1.5", "0.12345678901234568", "3"}, res.values)

	// A small first value keeps the column decimal, without loss of digits.
	res = collect(t, "{\"a\":1}\n{\"a\":1152921504606846977}\n{\"a\":-9007199254740993}", nil)
	require.Equal(t, DecimalType, res.colType)
	require.Equal(t, []string{"1", "1152921504606846977", "-9007199254740993"}, res.values)

	// A big first value makes a bigint column.
	res = collect(t, "{\"a\":9007199254740993}\n{\"a\":1}", nil)
	require.Equal(t, BigIntType, res.colType)
	require.Equal(t, []string{"9007199254740993", "1"}, res.values)

	// Beyond int64, the digits stay as text.
	res = collect(t, "{\"a\":1}\n{\"a\":123456789012345678901234}", nil)
	require.Equal(t, []string{"1", "123456789012345678901234"}, res.values)

	// Values in a JSON column keep their digits.
	res = collect(t, `{"a":{"x":1152921504606846977,"y":1.5}}`, func(ds *Datastream) { ds.Sp.Config.Flatten = -1 })
	require.Equal(t, JsonType, res.colType)
	require.Equal(t, []string{`{"a":{"x":1152921504606846977,"y":1.5}}`}, res.values)

	// The select path decodes the raw value again.
	res = collect(t, `[{"a":1152921504606846977,"b":1.5}]`, func(ds *Datastream) {
		ds.Sp.Config.Flatten = 0
		ds.Sp.Config.Select = []string{"a"}
	})
	require.Equal(t, []string{"1152921504606846977"}, res.values)

	// jmespath and jq get float64 values, as before.
	res = collect(t, `{"a":1152921504606846977}`, func(ds *Datastream) { ds.Sp.Config.Jmespath = "@" })
	require.Equal(t, DecimalType, res.colType)
	require.Equal(t, []string{"1152921504606847000"}, res.values)
}

func TestJSONNumberOutOfRange(t *testing.T) {
	for _, input := range []string{`{"a":1e400}`, `{"a":1e400,"b":1152921504606846977}`} {
		ds := NewDatastream(nil)
		err := ds.ConsumeJsonReader(strings.NewReader(input))
		if err == nil {
			_, err = ds.Collect(0)
		}
		require.ErrorContains(t, err, "cannot unmarshal number 1e400 into Go value of type float64", input)
	}
}

func TestJSONNumberReader(t *testing.T) {
	cases := map[string]bool{
		`{"a":123456789012345}`:             false, // 15 digits
		`{"a":1234567890123456}`:            true,
		`{"a":-9007199254740993}`:           true,
		`{"a":0.12345678901234567890}`:      false, // fraction digits
		`{"a":1.5,"b":12345678901234567}`:   true,
		`{"a":"12345678901234567"}`:         true, // text, a false positive is harmless
		`{"a":123456789,"b":1234567890123}`: false,
	}
	for input, found := range cases {
		// one byte for each read, so that each digit run spans reads
		nr := &numberReader{Reader: iotest.OneByteReader(strings.NewReader(input))}
		nr.decoder = json.NewDecoder(nr)
		var v any
		require.NoError(t, nr.decoder.Decode(&v), input)
		require.Equal(t, found, nr.found, input)
		_, err := io.ReadAll(nr)
		require.NoError(t, err)
	}
}

func TestJSONLargeIntegersReaderChannel(t *testing.T) {
	readerChn := make(chan *ReaderReady, 2)
	readerChn <- &ReaderReady{Reader: strings.NewReader(`{"id":1}`), URI: "file:///a.json"}
	readerChn <- &ReaderReady{Reader: strings.NewReader(`{"id":1152921504606846977}`), URI: "file:///b.json"}
	close(readerChn)

	ds := NewDatastream(nil)
	require.NoError(t, ds.ConsumeJsonReaderChl(readerChn, false))
	data, err := ds.Collect(0)
	require.NoError(t, err)
	require.Len(t, data.Rows, 2)

	idIdx := data.Columns.GetColumn("id").Position - 1
	require.Equal(t, "1", cast.ToString(data.Rows[0][idIdx]))
	require.Equal(t, "1152921504606846977", cast.ToString(data.Rows[1][idIdx]))
}
