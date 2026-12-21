package iop

import (
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cast"
	"github.com/stretchr/testify/assert"
)

// go test -benchmem -run='^$ github.com/slingdata-io/sling-cli/core/dbio/iop' -bench '^BenchmarkProcessDecimal'
func BenchmarkProcessDecimal1(b *testing.B) {
	sp := NewStreamProcessor()
	for n := 0; n < b.N; n++ {
		sp.CountDigits("1273192311231.9382471941")
	}
}
func BenchmarkProcessDecimal2(b *testing.B) {
	sp := NewStreamProcessor()
	for n := 0; n < b.N; n++ {
		sp.parseStringFloat("1273192311231.9382471941")
	}
}
func BenchmarkProcessDecimal3(b *testing.B) {
	sp := NewStreamProcessor()
	for n := 0; n < b.N; n++ {
		sp.parseStringDecimal("1273192311231.9382471941")
	}
}
func BenchmarkProcessDecimal4(b *testing.B) {
	sp := NewStreamProcessor()
	for n := 0; n < b.N; n++ {
		sp.parseStringRational("1273192311231.9382471941")
	}
}
func BenchmarkProcessDecimal5(b *testing.B) {
	sp := NewStreamProcessor()
	for n := 0; n < b.N; n++ {
		sp.parseStringBigFloat("1273192311231.9382471941")
	}
}
func BenchmarkProcessDecimal6(b *testing.B) {
	sp := NewStreamProcessor()
	for n := 0; n < b.N; n++ {
		sp.parseStringIsDecimal("1273192311231.9382471941")
	}
}
func BenchmarkProcessDecimal7(b *testing.B) {
	sp := NewStreamProcessor()
	for n := 0; n < b.N; n++ {
		sp.TruncateDecimalString("1273192311231.9382471941", 9)
	}
}

func TestStreamProcessor_countDigits(t *testing.T) {
	sp := NewStreamProcessor()

	tests := []struct {
		name      string
		number    string
		precision int
		scale     int
	}{
		// Integer cases
		{
			name:      "single digit",
			number:    "5",
			precision: 1,
			scale:     0,
		},
		{
			name:      "multiple digits",
			number:    "12345",
			precision: 5,
			scale:     0,
		},
		{
			name:      "zero",
			number:    "0",
			precision: 1,
			scale:     0,
		},
		{
			name:      "large integer",
			number:    "9876543210",
			precision: 10,
			scale:     0,
		},

		// Decimal cases
		{
			name:      "simple decimal",
			number:    "123.45",
			precision: 5, // total digits: 1+2+3+4+5 = 5
			scale:     2, // digits after decimal: 4+5 = 2
		},
		{
			name:      "decimal with zero integer part",
			number:    "0.123",
			precision: 4, // total digits: 0+1+2+3 = 4
			scale:     3, // digits after decimal: 1+2+3 = 3
		},
		{
			name:      "decimal with trailing zeros",
			number:    "123.450",
			precision: 6, // total digits: 1+2+3+4+5+0 = 6
			scale:     3, // digits after decimal: 4+5+0 = 3
		},
		{
			name:      "decimal with leading zeros",
			number:    "00123.45",
			precision: 7, // total digits: 0+0+1+2+3+4+5 = 7
			scale:     2, // digits after decimal: 4+5 = 2
		},
		{
			name:      "very small decimal",
			number:    "0.000001",
			precision: 7, // total digits: 0+0+0+0+0+0+1 = 7
			scale:     6, // digits after decimal: 0+0+0+0+0+1 = 6
		},
		{
			name:      "decimal with many places",
			number:    "123.456789012345",
			precision: 15, // total digits: 3 before + 12 after = 15
			scale:     12, // digits after decimal: 12
		},

		// Edge cases
		{
			name:      "empty string",
			number:    "",
			precision: 0,
			scale:     0,
		},
		{
			name:      "just decimal point",
			number:    ".",
			precision: 0,
			scale:     0,
		},
		{
			name:      "decimal point at start",
			number:    ".123",
			precision: 3, // total digits: 1+2+3 = 3
			scale:     3, // digits after decimal: 1+2+3 = 3
		},
		{
			name:      "decimal point at end",
			number:    "123.",
			precision: 3, // total digits: 1+2+3 = 3
			scale:     0, // no digits after decimal
		},
		{
			name:      "multiple decimal points", // This is an edge case - function will count digits after first dot
			number:    "12.34.56",
			precision: 6, // total digits: 1+2+3+4+5+6 = 6 (excluding decimal points)
			scale:     4, // digits after first decimal: 3+4+5+6 = 4
		},

		// Scientific notation (treated as string)
		{
			name:      "scientific notation",
			number:    "1.23e+10",
			precision: 7, // total digits: 1+2+3+e(letter not counted)+1+0 = 7
			scale:     6, // digits after decimal: 2+3+e+1+0 = 6 (e treated as character)
		},

		// Financial numbers
		{
			name:      "currency amount",
			number:    "1234567.89",
			precision: 9, // total digits: 1+2+3+4+5+6+7+8+9 = 9
			scale:     2, // digits after decimal: 8+9 = 2
		},
		{
			name:      "percentage",
			number:    "99.99",
			precision: 4, // total digits: 9+9+9+9 = 4
			scale:     2, // digits after decimal: 9+9 = 2
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			precision, scale := sp.CountDigits(tt.number)

			if precision != tt.precision {
				t.Errorf("countDigits(%q) precision = %d, want %d", tt.number, precision, tt.precision)
			}

			if scale != tt.scale {
				t.Errorf("countDigits(%q) scale = %d, want %d", tt.number, scale, tt.scale)
			}
		})
	}
}

func TestStreamProcessor_TruncateDecimalString(t *testing.T) {
	sp := NewStreamProcessor()

	tests := []struct {
		name     string
		number   string
		decCount int
		expected string
	}{
		// Basic decimal rounding
		{
			name:     "round to 2 decimals",
			number:   "123.456789",
			decCount: 2,
			expected: "123.45",
		},
		{
			name:     "round to 1 decimal",
			number:   "123.456789",
			decCount: 1,
			expected: "123.4",
		},
		{
			name:     "round to 0 decimals",
			number:   "123.456789",
			decCount: 0,
			expected: "123",
		},

		// Exact decimal count matches
		{
			name:     "exact decimal count match",
			number:   "123.45",
			decCount: 2,
			expected: "123.45",
		},
		{
			name:     "fewer decimals than requested",
			number:   "123.4",
			decCount: 3,
			expected: "123.4",
		},

		// Integer cases
		{
			name:     "integer with decimal count",
			number:   "123",
			decCount: 2,
			expected: "123",
		},

		// Edge cases with zeros
		{
			name:     "trailing zeros",
			number:   "123.450000",
			decCount: 2,
			expected: "123.45",
		},
		{
			name:     "leading zeros in decimal",
			number:   "123.001234",
			decCount: 3,
			expected: "123.001",
		},

		// Zero values
		{
			name:     "zero value",
			number:   "0.123456",
			decCount: 2,
			expected: "0.12",
		},
		{
			name:     "zero integer",
			number:   "0",
			decCount: 2,
			expected: "0",
		},

		// Large numbers
		{
			name:     "large number",
			number:   "1234567890.123456789",
			decCount: 4,
			expected: "1234567890.1234",
		},

		// Small decimals
		{
			name:     "very small decimal",
			number:   "0.000001234",
			decCount: 6,
			expected: "0.000001",
		},

		// Decimal point at end
		{
			name:     "decimal point at end",
			number:   "123.",
			decCount: 2,
			expected: "123.",
		},

		// Decimal point at start
		{
			name:     "decimal point at start",
			number:   ".123456",
			decCount: 2,
			expected: ".12",
		},

		// Empty string
		{
			name:     "empty string",
			number:   "",
			decCount: 2,
			expected: "",
		},

		// Just decimal point
		{
			name:     "just decimal point",
			number:   ".",
			decCount: 2,
			expected: ".",
		},

		// Non-numeric characters (should return original)
		{
			name:     "non-numeric string",
			number:   "abc",
			decCount: 2,
			expected: "abc",
		},
		{
			name:     "mixed characters",
			number:   "123.45abc",
			decCount: 2,
			expected: "123.45abc", // returns original when encountering non-digit
		},

		// Multiple decimal points (truncate at second decimal point)
		{
			name:     "multiple decimal points",
			number:   "12.34.56",
			decCount: 1,
			expected: "12.3", // truncate at second decimal point
		},

		// Negative numbers (note: the method doesn't handle signs, treats as non-digit)
		{
			name:     "negative number",
			number:   "-123.456",
			decCount: 2,
			expected: "-123.45",
		},

		// Scientific notation (treated as string)
		{
			name:     "scientific notation",
			number:   "1.23e+10",
			decCount: 2,
			expected: "1.23e+10", // returns original due to 'e' being non-digit
		},

		// Very high decimal count
		{
			name:     "very high decimal count",
			number:   "123.456",
			decCount: 100,
			expected: "123.456",
		},

		// Negative decimal count behavior
		{
			name:     "negative decimal count",
			number:   "123.456",
			decCount: -1,
			expected: "123", // truncates at decimal point since -1 <= 0
		},

		// Edge case: zero decimal count
		{
			name:     "zero decimal count with integer",
			number:   "123",
			decCount: 0,
			expected: "123",
		},

		// Very long decimal precision
		{
			name:     "very long decimal",
			number:   "1.123456789012345678901234567890",
			decCount: 10,
			expected: "1.1234567890",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := sp.TruncateDecimalString(tt.number, tt.decCount)

			if result != tt.expected {
				t.Errorf("RoundDecimalString(%q, %d) = %q, want %q", tt.number, tt.decCount, result, tt.expected)
			}
		})
	}
}

type testDecomposer struct {
	form     byte
	negative bool
	coef     []byte
	exp      int32
}

func (d testDecomposer) Decompose(buf []byte) (byte, bool, []byte, int32) {
	return d.form, d.negative, d.coef, d.exp
}

func TestDecomposedToRat(t *testing.T) {
	cases := []struct {
		dec    testDecomposer
		expect string
	}{
		{testDecomposer{coef: big.NewInt(35987).Bytes(), exp: -3}, "35.987"},
		{testDecomposer{coef: big.NewInt(12).Bytes(), negative: true, exp: -1}, "-1.2"},
		{testDecomposer{coef: big.NewInt(5).Bytes(), exp: 2}, "500"},
		{testDecomposer{coef: nil, exp: 0}, "0"},
	}
	for _, c := range cases {
		r := decomposedToRat(c.dec)
		if assert.NotNil(t, r) {
			assert.Equal(t, c.expect, strings.TrimRight(strings.TrimRight(r.FloatString(6), "0"), "."), c.expect)
		}
	}

	assert.Nil(t, decomposedToRat(testDecomposer{form: 2})) // NaN

	sp := NewStreamProcessor()
	col := &Column{Name: "d", Type: DecimalType, DbScale: 3}
	assert.Equal(t, DecimalType, sp.CheckType(testDecomposer{}))
	val := sp.CastVal(0, testDecomposer{coef: big.NewInt(35987).Bytes(), exp: -3}, col)
	assert.Equal(t, "35.987", cast.ToString(val))
}

func TestStreamProcessorCastThousands(t *testing.T) {
	sp := NewStreamProcessor()

	intCol := &Column{Name: "n", Type: BigIntType}
	assert.Equal(t, int64(1234567), sp.CastVal(0, "1,234,567", intCol))
	assert.Equal(t, int64(1234567), sp.CastVal(0, []byte("1,234,567"), intCol))
	assert.Equal(t, BigIntType, intCol.Type)

	decCol := &Column{Name: "d", Type: DecimalType}
	assert.Equal(t, "1234.50", sp.CastVal(1, "1,234.50", decCol))
	assert.Equal(t, "1.5", sp.CastVal(1, "1,5", decCol))
}

func TestStreamProcessorCastFractionToInt(t *testing.T) {
	ds := NewDatastream(Columns{{Name: "n", Type: BigIntType, Position: 1}})
	assert.Equal(t, int64(3), ds.Sp.CastVal(0, float64(3), &ds.Columns[0]))
	assert.Equal(t, 2.5, ds.Sp.CastVal(0, 2.5, &ds.Columns[0]))
	assert.Equal(t, DecimalType, ds.Columns[0].Type)

	// a typed column keeps its type
	ds = NewDatastream(Columns{{Name: "n", Type: BigIntType, Position: 1, Sourced: true}})
	assert.Equal(t, int64(2), ds.Sp.CastVal(0, 2.5, &ds.Columns[0]))
	assert.Equal(t, BigIntType, ds.Columns[0].Type)
}

// Binary bytes that look like JSON must stay []byte. A string makes Oracle
// read the BLOB value as hex (ORA-01465).
func TestStreamProcessorCastBinaryLikeJson(t *testing.T) {
	ds := NewDatastream(Columns{{Name: "b", Type: BinaryType, Position: 1, Sourced: true}})
	for _, val := range [][]byte{
		{'"', 0x00, 0xff, '"'},
		{'{', 0x0a, '}'},
		{'[', 0x2c, ']'},
		[]byte(`{"a":1}`),
		{0x00, 0xff},
	} {
		assert.Equal(t, val, ds.Sp.CastVal(0, val, &ds.Columns[0]))
	}
	assert.Equal(t, BinaryType, ds.Columns[0].Type)

	// a string column keeps the JSON text as a string
	ds = NewDatastream(Columns{{Name: "s", Type: StringType, Position: 1, Sourced: true}})
	assert.Equal(t, `{"a":1}`, ds.Sp.CastVal(0, []byte(`{"a":1}`), &ds.Columns[0]))
}

func TestNormalizeNumberText(t *testing.T) {
	tests := []struct{ in, out string }{
		{"3000", "3000"},
		{"1,234,567", "1234567"},
		{"-1,234,567.89", "-1234567.89"},
		{"1,234.5", "1234.5"},
		{"+12,345,678", "+12345678"},
		{"1,5", "1.5"},
		{"-1,5", "-1.5"},
		{"45,3828582763672", "45.3828582763672"},
		{"0,500", "0.500"},
		{"1234,567", "1234.567"},
		{"3,000", "3,000"},
		{"-3,000", "-3,000"},
		{"1.234,56", "1.234,56"},
		{"1,23,456", "1,23,456"},
		{"a,b", "a,b"},
		{",5", ",5"},
		{"1,", "1,"},
		{"1,234,", "1,234,"},
		{"1,234.", "1,234."},
		{"1,234.5a", "1,234.5a"},
		{"", ""},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.out, normalizeNumberText(tt.in), tt.in)
	}
}

// go test -benchmem -run='^$' -bench '^BenchmarkNormalizeNumberText' ./core/dbio/iop
func BenchmarkNormalizeNumberText(b *testing.B) {
	inputs := []struct{ name, val string }{
		{"no_comma", "1273192311231.9382471941"},
		{"decimal_comma", "45,3828582763672"},
		{"thousands", "-1,234,567.89"},
		{"ambiguous", "3,000"},
	}
	for _, in := range inputs {
		b.Run(in.name+"/current", func(b *testing.B) {
			b.ReportAllocs()
			for n := 0; n < b.N; n++ {
				_ = strings.Replace(in.val, ",", ".", 1)
			}
		})
		b.Run(in.name+"/normalize", func(b *testing.B) {
			b.ReportAllocs()
			for n := 0; n < b.N; n++ {
				_ = normalizeNumberText(in.val)
			}
		})
	}
}

func TestCastToStringCSVDatetimeUTC(t *testing.T) {
	sp := NewStreamProcessor()
	sp.Config.DatetimeFormat = "2006-01-02 15:04:05.000Z"
	sp.Config.DatetimeUTC = true

	ts := time.Date(2026, 3, 8, 1, 30, 0, 0, time.FixedZone("", -5*3600))
	assert.Equal(t, "2026-03-08 06:30:00.000Z", sp.CastToStringCSV(0, ts, TimestampzType))
	ts = time.Date(2026, 11, 14, 9, 0, 0, 0, time.FixedZone("", 5*3600+1800))
	assert.Equal(t, "2026-11-14 03:30:00.000Z", sp.CastToStringCSV(0, ts, TimestampzType))
}

func TestStreamProcessor_DatetimeOffsetCSVRoundTrip(t *testing.T) {
	inputs := []string{
		"2026-11-14T09:00:00+05:30",
		"2026-11-14T09:00:00-03:30",
		"2026-03-08T01:30:00-05:00",
		"2026-11-14T09:00:00.123456+05:45",
	}

	for _, input := range inputs {
		sp := NewStreamProcessor()
		want, err := time.Parse(time.RFC3339Nano, input)
		if !assert.NoError(t, err) {
			continue
		}

		csvVal := sp.CastToStringCSV(0, want, DatetimeType)
		got, err := NewStreamProcessor().ParseTime(csvVal)
		if assert.NoError(t, err, csvVal) {
			assert.True(t, want.Equal(got), "%s -> %s -> %s", input, csvVal, got.Format(time.RFC3339Nano))
			_, wantOffset := want.Zone()
			_, gotOffset := got.Zone()
			assert.Equal(t, wantOffset, gotOffset, "%s -> %s", input, csvVal)
		}
	}

	// whole-hour offsets keep the short form
	sp := NewStreamProcessor()
	ts, _ := time.Parse(time.RFC3339, "2026-03-08T01:30:00-05:00")
	assert.Equal(t, "2026-03-08 01:30:00 -05", sp.CastToStringCSV(0, ts, DatetimeType))

	// CSV values written by earlier versions with an hour-only offset
	for csvVal, want := range map[string]string{
		"2026-03-08 01:30:00 -05":   "2026-03-08T06:30:00Z",
		"2026-11-14 09:00:00 +05":   "2026-11-14T04:00:00Z",
		"2026-11-14 09:00:00.5 +01": "2026-11-14T08:00:00.5Z",
		"2026-11-14 09:00:00 +00":   "2026-11-14T09:00:00Z",
		"2026-11-14 09:00:00 UTC":   "2026-11-14T09:00:00Z",
	} {
		got, err := NewStreamProcessor().ParseTime(csvVal)
		if assert.NoError(t, err, csvVal) {
			assert.Equal(t, want, got.UTC().Format(time.RFC3339Nano), csvVal)
		}
	}
}

func TestStreamProcessorInfinityCount(t *testing.T) {
	newCols := func() Columns {
		return NewColumns(
			Column{Name: "d", Type: DateType, Sourced: true},
			Column{Name: "ts", Type: TimestampType, Sourced: true},
		)
	}
	vals := []any{"infinity", "-infinity", "2024-01-02", "0000-00-00", "garbage", nil}

	// a concurrent reader must not race with the cast loop
	sp := NewStreamProcessor()
	cols := newCols()
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				sp.InfinityCounts()
			}
		}
	}()

	for _, val := range vals {
		row := sp.CastRow([]any{val, val}, cols)
		switch val {
		case "infinity", "-infinity", "garbage":
			assert.Equal(t, val, row[0], "the value does not change")
			assert.Equal(t, val, row[1], "the value does not change")
		}
	}
	close(stop)
	<-done

	counts := sp.InfinityCounts()
	assert.Equal(t, map[string]int64{"d": 2, "ts": 2}, counts)

	// the result is a copy
	counts["d"] = 99
	assert.Equal(t, int64(2), sp.InfinityCounts()["d"])

	// the dataflow sums the streams
	df := NewDataflow()
	for range 2 {
		ds := NewDatastream(newCols())
		for _, val := range vals {
			ds.Sp.CastRow([]any{val, val}, ds.Columns)
		}
		df.Streams = append(df.Streams, ds)
	}
	assert.Equal(t, map[string]int64{"d": 4, "ts": 4}, df.InfinityCounts())

	var nilDf *Dataflow
	assert.Empty(t, nilDf.InfinityCounts())
}
