package iop

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
	"weak"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/flarco/g"
	"github.com/samber/lo"
	"github.com/shopspring/decimal"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/spf13/cast"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// refCastToStringSafeMask is the old bytes counter: the string mask of a value.
func refCastToStringSafeMask(sp *StreamProcessor, val any, valType ...ColumnType) string {
	typ := ColumnType("")
	if _, ok := val.(time.Time); ok {
		typ = DatetimeType
	}
	if len(valType) > 0 {
		typ = valType[0]
	}

	switch {
	case val == nil:
		return ""
	case sp.Config.BoolAsInt && typ.IsBool():
		return "0"
	case typ.IsBool():
		return cast.ToString(val)
	case typ.IsDecimal() || typ.IsFloat():
		if _, ok := val.(decimal.Decimal); ok {
			return "000.0000"
		}
		return cast.ToString(val)
	case typ.IsDate():
		return "2006-01-02"
	case typ.IsDatetime():
		return "2006-01-02 15:04:05.999999 +00"
	default:
		return cast.ToString(val)
	}
}

func refRowBytes(sp *StreamProcessor, row []any, cols Columns) (total uint64) {
	for i, val := range row {
		var s string
		if i < len(cols) {
			s = refCastToStringSafeMask(sp, val, cols[i].Type)
		} else {
			s = refCastToStringSafeMask(sp, val)
		}
		total += uint64(len(s)) + 1
	}
	return total
}

type testStringer struct{}

func (testStringer) String() string { return "stringer" }

func TestDatastreamRowBytesParity(t *testing.T) {
	now := time.Date(2024, 5, 6, 7, 8, 9, 123456789, time.UTC)
	dec := decimal.RequireFromString("12345.678900")
	bigDec := decimal.RequireFromString("-123456789012345678901234567890.123456789")

	types := []ColumnType{
		StringType, TextType, BoolType, SmallIntType, IntegerType, BigIntType,
		DecimalType, FloatType, DateType, DatetimeType, TimestampType,
		TimestampzType, JsonType, BinaryType, "",
	}
	values := []any{
		nil, true, false, "", "abc", "1", "true", "世界", []byte("bytes"), []byte{},
		int(0), int(-7), int8(-128), int16(300), int32(-70000), int64(math.MinInt64), int64(math.MaxInt64),
		uint(5), uint8(255), uint16(65535), uint32(4294967295), uint64(math.MaxUint64),
		float32(0.1), float32(-3.5e10), float32(1e-7), float64(0.1), float64(-1234.5678), float64(1e21), math.Inf(1),
		dec, bigDec, decimal.Zero,
		now, time.Time{},
		map[string]any{"a": 1}, []any{1, "b"}, testStringer{}, json.Number("12.50"),
	}

	for _, boolAsInt := range []bool{false, true} {
		for _, typ := range types {
			t.Run(fmt.Sprintf("boolAsInt=%v/%s", boolAsInt, typ), func(t *testing.T) {
				ds := NewDatastream(Columns{{Name: "c", Type: typ}})
				ds.Sp.Config.BoolAsInt = boolAsInt
				for _, val := range values {
					row := []any{val}
					assert.Equal(t, refRowBytes(ds.Sp, row, ds.Columns), ds.rowBytes(row), "value %#v", val)
				}
			})
		}
	}

	t.Run("mixed row", func(t *testing.T) {
		cols := Columns{
			{Name: "id", Type: BigIntType}, {Name: "dec", Type: DecimalType}, {Name: "str", Type: StringType},
			{Name: "flag", Type: BoolType}, {Name: "ts", Type: TimestampType}, {Name: "d", Type: DateType},
			{Name: "f", Type: FloatType}, {Name: "n", Type: IntegerType},
		}
		ds := NewDatastream(cols)
		rows := [][]any{
			{int64(-42), dec, "x", "1", now, now, float32(0.1), int64(-9)},
			{int64(7), int64(12), "yy", true, now, "2024-01-01", float64(2.5), nil},
			{int64(7), 1.5, nil, false, nil, nil, dec, int8(-1)},
			{int64(1), dec, "z", true, now, now, 0.5, 1, now, "extra", 3}, // more values than columns
		}
		for _, row := range rows {
			assert.Equal(t, refRowBytes(ds.Sp, row, cols), ds.rowBytes(row), "row %#v", row)
		}
	})

	t.Run("decimal in non-decimal column is a string length", func(t *testing.T) {
		ds := NewDatastream(Columns{{Name: "s", Type: StringType}})
		assert.EqualValues(t, len(dec.String())+1, ds.rowBytes([]any{dec}))
		ds = NewDatastream(Columns{{Name: "d", Type: DecimalType}})
		assert.EqualValues(t, 9, ds.rowBytes([]any{dec}))
	})

	t.Run("time without a column type is a datetime", func(t *testing.T) {
		ds := NewDatastream(nil)
		assert.EqualValues(t, 31, ds.rowBytes([]any{now}))
	})

	t.Run("bool column with a string", func(t *testing.T) {
		ds := NewDatastream(Columns{{Name: "b", Type: BoolType}})
		assert.EqualValues(t, 2, ds.rowBytes([]any{"1"}))
		assert.EqualValues(t, 5, ds.rowBytes([]any{true}))
	})
}

// No allocation for the common types.
func TestDatastreamRowBytesNoAlloc(t *testing.T) {
	ds := NewDatastream(Columns{
		{Name: "i", Type: BigIntType}, {Name: "s", Type: StringType}, {Name: "f", Type: FloatType},
		{Name: "b", Type: BoolType}, {Name: "d", Type: DateType}, {Name: "t", Type: DatetimeType},
	})
	row := []any{int64(-123456), "abc", float64(1234.5678), true, time.Now(), time.Now()}
	allocs := testing.AllocsPerRun(100, func() { ds.rowBytes(row) })
	assert.Zero(t, allocs)
}

// The consumer changes the values of each row in place, and the stream
// changes a column type while rows are pushed. The byte count must come from
// the values that the producer pushed (SLING-128). Run with -race.
func TestDatastreamBytesInline(t *testing.T) {
	columns := NewColumnsFromFields("a", "b")
	ds := NewDatastream(columns)

	long := strings.Repeat("x", 10000)
	consumed := make(chan int)
	go func() {
		n := 0
		for batch := range ds.BatchChan {
			for row := range batch.Rows() {
				row[0], row[1] = long, long
				n++
			}
		}
		consumed <- n
	}()

	// another goroutine changes a column type, like the dataflow does
	changed := make(chan struct{})
	go func() {
		defer close(changed)
		for i := range 200 {
			ds.ChangeColumn(1, []ColumnType{StringType, BigIntType}[i%2])
		}
	}()

	const rows = 5000
	for i := range rows {
		ds.Push([]any{"abc", cast.ToString(i % 10)})
	}
	<-changed
	ds.SetReady()
	ds.Close()
	require.Equal(t, rows, <-consumed)

	assert.Equal(t, uint64(rows*6), ds.Bytes.Load()) // "abc,9\n"
}

func TestDatastreamBytesDisabled(t *testing.T) {
	t.Setenv("SLING_PROCESS_BW", "false")
	ds := NewDatastream(NewColumnsFromFields("a"))
	go func() {
		for batch := range ds.BatchChan {
			for range batch.Rows() {
			}
		}
	}()
	for range 1000 {
		ds.Push([]any{"abc"})
	}
	ds.SetReady()
	ds.Close()
	assert.Zero(t, ds.Bytes.Load())
}

// The relay stream of MergeDataflow does not count bytes. Two sources race on
// the column merge of the dataflow (not related to the count), so use one.
func TestDatastreamMergeDataflowNoRelayBytes(t *testing.T) {
	var sources []*Datastream
	for range 1 {
		i := 0
		ds := NewDatastreamIt(context.Background(), NewColumns(Column{Name: "id", Type: BigIntType}, Column{Name: "name", Type: StringType}), func(it *Iterator) bool {
			if i >= 3000 {
				return false
			}
			i++
			it.Row = []any{int64(i), "abc"}
			return true
		})
		require.NoError(t, ds.Start())
		sources = append(sources, ds)
	}

	df, err := MakeDataFlow(sources...)
	require.NoError(t, err)
	dsN := MergeDataflow(df)
	n := 0
	for range dsN.Rows() {
		n++
	}
	require.NoError(t, df.Err())
	require.Equal(t, 3000, n)

	var want uint64
	for i := 1; i <= 3000; i++ {
		want += uint64(len(cast.ToString(i)) + 1 + len("abc") + 1)
	}
	assert.Equal(t, want, sources[0].Bytes.Load())
	assert.Zero(t, dsN.Bytes.Load())
	inBytes, _ := df.Bytes()
	assert.Equal(t, want, inBytes)
}

// relayDataflow makes a dataflow of started source streams of n rows each. The
// row values are "<name>-<i>", "v", and "x<i>" for each extra column. It feeds
// the streams like PushStreamChan does, and merges the columns of each stream
// into the dataflow while the relay runs. It does not add columns to a stream
// that runs: that is a race in PushStreamChan, outside of MergeDataflow.
func relayDataflow(t testing.TB, n int, names []string, cols []Columns) *Dataflow {
	var sources []*Datastream
	for k, name := range names {
		i := 0
		ds := NewDatastreamIt(context.Background(), cols[k], func(it *Iterator) bool {
			if i >= n {
				return false
			}
			i++
			row := []any{fmt.Sprintf("%s-%d", name, i), "v"}
			for len(row) < len(cols[k]) {
				row = append(row, fmt.Sprintf("x%d", i))
			}
			it.Row = row
			return true
		})
		ds.Inferred = true
		require.NoError(t, ds.Start())
		sources = append(sources, ds)
	}

	df := NewDataflow()
	df.mux.Lock()
	df.Columns = sources[0].Columns.Clone()
	df.mux.Unlock()
	df.SetReady()
	go func() {
		defer close(df.StreamCh)
		for k, ds := range sources {
			if k > 0 {
				df.MergeColumns(ds.Columns.Clone(), false)
			}
			df.StreamCh <- ds
		}
	}()
	return df
}

// MergeDataflow relays rows in chunks, and the relay asks dsN for new columns.
// Three sources, the second one adds a column. Run with -race.
func TestDatastreamMergeDataflowChunked(t *testing.T) {
	strCol := func(name string) Column { return Column{Name: name, Type: StringType} }
	for _, n := range []int{1, 255, 256, 257, 10000} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			df := relayDataflow(t, n, []string{"a", "b", "c"}, []Columns{
				NewColumns(strCol("id"), strCol("name")),
				NewColumns(strCol("id"), strCol("name"), strCol("extra")),
				NewColumns(strCol("id"), strCol("name")),
			})
			dsN := MergeDataflow(df)

			var rows [][]any
			for row := range dsN.Rows() {
				rows = append(rows, row)
			}
			require.NoError(t, df.Err())
			require.NoError(t, dsN.Err())
			require.Len(t, rows, 3*n)
			require.Len(t, dsN.Columns, 3)

			for k, name := range []string{"a", "b", "c"} {
				for i := 1; i <= n; i++ {
					row := rows[k*n+i-1]
					for len(row) < 3 {
						row = append(row, nil) // dsN pads with the batch columns
					}
					var extra any
					if name == "b" {
						extra = fmt.Sprintf("x%d", i)
					}
					require.Equal(t, []any{fmt.Sprintf("%s-%d", name, i), "v", extra}, row)
				}
			}
			assert.Zero(t, dsN.Bytes.Load())
		})
	}
}

// Two sources, the second one adds a column. Each dsN batch has rows of its own width.
func TestDatastreamMergeDataflowColumnAdd(t *testing.T) {
	strCol := func(name string) Column { return Column{Name: name, Type: StringType} }
	const n = 5000
	for range 20 {
		df := relayDataflow(t, n, []string{"a", "b"}, []Columns{
			NewColumns(strCol("id"), strCol("name")),
			NewColumns(strCol("id"), strCol("name"), strCol("extra")),
		})
		dsN := MergeDataflow(df)

		cnt := 0
		for batch := range dsN.BatchChan {
			cols := len(batch.Columns)
			for row := range batch.Rows() {
				require.Len(t, row, cols)
				cnt++
			}
		}
		require.NoError(t, df.Err())
		require.Equal(t, 2*n, cnt)
	}
}

// TestDataflowBufferAfterClose checks that a small stream which closes before
// the dataflow takes it still gives its buffer to the dataflow.
func TestDataflowBufferAfterClose(t *testing.T) {
	columns := NewColumnsFromFields("a")
	ds := NewDatastream(columns)
	ds.Buffer = [][]any{{"1"}, {"2"}, {"3"}}
	ds.SetReady()
	ds.Close()
	require.Nil(t, ds.Buffer)

	df, err := MakeDataFlow(ds)
	require.NoError(t, err)
	assert.Len(t, df.Buffer, 3)
}

func TestEncodeRowAsJSONObject(t *testing.T) {
	stringCol := func(name string) Column { return Column{Name: name, Type: StringType} }
	jsonCol := func(name string) Column { return Column{Name: name, Type: JsonType} }

	tests := []struct {
		name    string
		row     []any
		columns Columns
		want    string
		wantErr bool
	}{
		{
			name:    "empty row produces empty object",
			row:     []any{},
			columns: Columns{},
			want:    `{}`,
		},
		{
			name:    "single field",
			row:     []any{42},
			columns: Columns{stringCol("id")},
			want:    `{"id":42}`,
		},
		{
			name:    "multiple fields preserve column order (not alphabetical)",
			row:     []any{1, "alice", true},
			columns: Columns{stringCol("zeta"), stringCol("alpha"), stringCol("mu")},
			want:    `{"zeta":1,"alpha":"alice","mu":true}`,
		},
		{
			name:    "nil values render as JSON null",
			row:     []any{nil, "x", nil},
			columns: Columns{stringCol("a"), stringCol("b"), stringCol("c")},
			want:    `{"a":null,"b":"x","c":null}`,
		},
		{
			name:    "JSON-typed column with valid JSON object string is inlined",
			row:     []any{`{"k":1}`},
			columns: Columns{jsonCol("payload")},
			want:    `{"payload":{"k":1}}`,
		},
		{
			name:    "JSON-typed column with valid JSON array string is inlined",
			row:     []any{`[1,2,3]`},
			columns: Columns{jsonCol("payload")},
			want:    `{"payload":[1,2,3]}`,
		},
		{
			name:    "JSON-typed column with literal 'null' string becomes JSON null",
			row:     []any{"null"},
			columns: Columns{jsonCol("payload")},
			want:    `{"payload":null}`,
		},
		{
			name:    "JSON-typed column with non-JSON-looking string stays quoted",
			row:     []any{"hello"},
			columns: Columns{jsonCol("payload")},
			want:    `{"payload":"hello"}`,
		},
		{
			name:    "JSON-typed column with malformed JSON-looking string stays quoted",
			row:     []any{"{not-json"},
			columns: Columns{jsonCol("payload")},
			want:    `{"payload":"{not-json"}`,
		},
		{
			name:    "string-typed column with JSON-looking string stays quoted (no inlining)",
			row:     []any{`{"k":1}`},
			columns: Columns{stringCol("payload")},
			want:    `{"payload":"{\"k\":1}"}`,
		},
		{
			name:    "column names with special characters are escaped",
			row:     []any{1, 2},
			columns: Columns{stringCol(`a"b`), stringCol("c\nd")},
			want:    `{"a\"b":1,"c\nd":2}`,
		},
		{
			name:    "values with special characters are escaped",
			row:     []any{`he said "hi"` + "\n"},
			columns: Columns{stringCol("msg")},
			want:    `{"msg":"he said \"hi\"\n"}`,
		},
		{
			name:    "row longer than columns is truncated",
			row:     []any{1, 2, 3, 4},
			columns: Columns{stringCol("a"), stringCol("b")},
			want:    `{"a":1,"b":2}`,
		},
		{
			name:    "row shorter than columns stops at row length",
			row:     []any{1},
			columns: Columns{stringCol("a"), stringCol("b")},
			want:    `{"a":1}`,
		},
		{
			name:    "mixed JSON and scalar columns keep declared order",
			row:     []any{1, `{"nested":true}`, "tail"},
			columns: Columns{stringCol("id"), jsonCol("meta"), stringCol("tag")},
			want:    `{"id":1,"meta":{"nested":true},"tag":"tail"}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := encodeRowAsJSONObject(tt.row, tt.columns)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got none; output=%s", string(got))
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if string(got) != tt.want {
				t.Fatalf("output mismatch\n  got:  %s\n  want: %s", string(got), tt.want)
			}
			// Belt-and-suspenders: every successful result must be valid JSON.
			if !json.Valid(got) {
				t.Fatalf("output is not valid JSON: %s", string(got))
			}
		})
	}
}

func TestReaderReadyRetriesFailedOpenAndClose(t *testing.T) {
	opens := 0
	rr := &ReaderReady{
		URI: "s3://bucket/file.csv",
		Open: func() (io.Reader, error) {
			opens++
			if opens == 1 {
				return nil, errors.New("temporary")
			}
			return io.NopCloser(strings.NewReader("ok")), nil
		},
	}

	if _, err := rr.GetReader(); err == nil {
		t.Fatal("expected first Open to fail")
	}
	r, err := rr.GetReader()
	if err != nil {
		t.Fatalf("retry should succeed: %v", err)
	}
	if opens != 2 {
		t.Fatalf("opens=%d, want 2", opens)
	}
	buf := make([]byte, 2)
	n, _ := r.Read(buf)
	if string(buf[:n]) != "ok" {
		t.Fatalf("got %q", buf[:n])
	}
	if err := rr.Close(); err != nil {
		t.Fatal(err)
	}
	if err := rr.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := rr.GetReader(); err == nil {
		t.Fatal("GetReader after Close should fail")
	}
}

// dsArrowTestMetadata requests every metadata column the task layer can ask for.
func dsArrowTestMetadata() Metadata {
	return Metadata{
		SyncedAt:  KeyValue{Key: "_sling_loaded_at", Value: time.Date(2026, 9, 22, 10, 0, 0, 0, time.UTC)},
		SyncedOp:  KeyValue{Key: "_sling_synced_op", Value: "I"},
		SyncedSeq: KeyValue{Key: "_sling_synced_seq", Value: int64(0)},
		StreamURL: KeyValue{Key: "_sling_stream_url", Value: "table/one"},
		RowID:     KeyValue{Key: "_sling_row_id"},
		ExecID:    KeyValue{Key: "_sling_exec_id", Value: "exec-1"},
		RowNum:    KeyValue{Key: "_sling_row_num"},
	}
}

// TestDatastreamMetaColumnValues pins the shared definitions: the same builder
// feeds the row path and the lane, so this is the contract for both.
func TestDatastreamMetaColumnValues(t *testing.T) {
	ds := &Datastream{
		Columns: Columns{
			{Name: "id", Type: BigIntType, Position: 1},
			{Name: "_sling_row_num", Type: BigIntType, Position: 2},
		},
		Metadata: dsArrowTestMetadata(),
	}

	cols := ds.metaColumnValues()
	require.Len(t, cols, 7)

	assert.Equal(t, []string{
		"_sling_loaded_at", "_sling_synced_op", "_sling_synced_seq",
		"_sling_stream_url", "_sling_row_num_", "_sling_row_id", "_sling_exec_id",
	}, lo.Map(cols, func(mc MetaColumn, _ int) string { return mc.Column.Name }),
		"the source column named _sling_row_num keeps its place, so that column is renamed")
	assert.Equal(t, 3, cols[0].Column.Position, "positions follow the stream columns")
	assert.Equal(t, TimestampzType, cols[0].Column.Type)
	assert.Equal(t, BigIntType, cols[2].Column.Type)
	assert.Equal(t, StringType, cols[1].Column.Type)
	assert.Equal(t, 4, cols[1].Column.DbPrecision)

	// row numbers and the synced sequence count rows, the rest are fixed
	assert.Equal(t, int64(1), cols[4].Value(1))
	assert.Equal(t, int64(7), cols[4].Value(7))
	assert.Equal(t, int64(1), cols[2].Value(1), "the synced sequence counts from the config value")
	assert.Equal(t, int64(2), cols[2].Value(2))
	assert.Equal(t, "I", cols[1].Value(1))
	assert.Equal(t, "exec-1", cols[6].Value(1))
	assert.Equal(t, "table/one", cols[3].Value(1))
	assert.Equal(t, time.Date(2026, 9, 22, 10, 0, 0, 0, time.UTC), cols[0].Value(1))

	rowID, ok := cols[5].Value(1).(string)
	require.True(t, ok, "the row id is a string")
	assert.Len(t, rowID, 27, "the row id is a ksuid")
	otherID, _ := cols[5].Value(1).(string)
	assert.NotEqual(t, rowID, otherID, "every row gets its own id")
}

// TestDatastreamMetaColumnValues_None covers a stream with no metadata columns.
func TestDatastreamMetaColumnValues_None(t *testing.T) {
	ds := &Datastream{Columns: Columns{{Name: "id", Type: BigIntType, Position: 1}}}
	assert.Empty(t, ds.metaColumnValues())
}

// TestDatastreamArrow_MetaColumns covers the lane: the datastream reports the
// metadata columns, the sample carries them, every record carries one value per
// row, and the counters run across records.
func TestDatastreamArrow_MetaColumns(t *testing.T) {
	origSampleSize := SampleSize
	SampleSize = 2
	defer func() { SampleSize = origSampleSize }()

	e := dsArrowTestEnvNew(t, 8)
	e.ds.Metadata = dsArrowTestMetadata()

	recs := []arrow.RecordBatch{
		dsArrowTestRecord(t, e.alloc, e.schema, [][]any{{int64(1), "a"}, {int64(2), "b"}}),
		dsArrowTestRecord(t, e.alloc, e.schema, [][]any{{int64(3), nil}}),
	}
	for _, rec := range recs {
		require.NoError(t, e.rs.Push(rec))
	}
	e.rs.Close(nil)

	require.NoError(t, e.ds.Start())

	wantNames := []string{
		"id", "name",
		"_sling_loaded_at", "_sling_synced_op", "_sling_synced_seq",
		"_sling_stream_url", "_sling_row_num", "_sling_row_id", "_sling_exec_id",
	}
	assert.Equal(t, wantNames, e.ds.Columns.Names(), "the datastream reports the metadata columns")
	assert.Len(t, e.ds.Buffer, 2, "the sample is the first record")
	require.Len(t, e.ds.Buffer[0], len(wantNames), "the sample rows carry the metadata values")
	assert.Equal(t, "I", e.ds.Buffer[0][3])
	assert.Equal(t, int64(1), e.ds.Buffer[0][6])
	assert.Equal(t, "I", e.ds.Buffer[1][3])
	assert.Equal(t, int64(2), e.ds.Buffer[1][6])

	// the records carry the values the sink writes
	rec, ok := e.rs.Next()
	require.True(t, ok, "the peeked record comes back")
	idx := openFakeIndex(rec)
	require.Len(t, rec.Schema().Fields(), len(wantNames))

	assert.Equal(t, int64(1), openFakeVal(t, rec, idx["_sling_row_num"], 0))
	assert.Equal(t, int64(2), openFakeVal(t, rec, idx["_sling_row_num"], 1))
	assert.Equal(t, int64(1), openFakeVal(t, rec, idx["_sling_synced_seq"], 0))
	assert.Equal(t, int64(2), openFakeVal(t, rec, idx["_sling_synced_seq"], 1))
	assert.Equal(t, "I", openFakeVal(t, rec, idx["_sling_synced_op"], 0))
	assert.Equal(t, "exec-1", openFakeVal(t, rec, idx["_sling_exec_id"], 0))
	assert.Equal(t, "table/one", openFakeVal(t, rec, idx["_sling_stream_url"], 0))
	assert.Equal(t, time.Date(2026, 9, 22, 10, 0, 0, 0, time.UTC), openFakeVal(t, rec, idx["_sling_loaded_at"], 0))
	assert.Len(t, openFakeVal(t, rec, idx["_sling_row_id"], 0), 27)
	assert.NotEqual(t,
		openFakeVal(t, rec, idx["_sling_row_id"], 0),
		openFakeVal(t, rec, idx["_sling_row_id"], 1),
	)
	rec.Release()

	rec, ok = e.rs.Next()
	require.True(t, ok)
	idx = openFakeIndex(rec)
	assert.Equal(t, int64(3), openFakeVal(t, rec, idx["_sling_row_num"], 0), "the counters run across records")
	assert.Equal(t, int64(3), openFakeVal(t, rec, idx["_sling_synced_seq"], 0))
	rec.Release()

	_, ok = e.rs.Next()
	assert.False(t, ok)
}

// metaOrderLane records the schema the transform was handed, so the test can
// tell whether the metadata columns were appended before the stages ran.
type metaOrderLane struct {
	*openFakeLane
	sawFields []string
}

func (l *metaOrderLane) NewTransform(stages []map[string]string, sp *StreamProcessor) (RecordTransform, error) {
	return &metaOrderTransform{lane: l}, nil
}

type metaOrderTransform struct {
	lane *metaOrderLane
}

func (t *metaOrderTransform) Transform(rec arrow.RecordBatch, cols Columns) (arrow.RecordBatch, Columns, error) {
	for _, f := range rec.Schema().Fields() {
		t.lane.sawFields = append(t.lane.sawFields, f.Name)
	}
	return rec, cols, nil
}

// TestDatastreamArrow_MetaColumnsNil covers a stream that never sets metadata:
// no columns are appended and the records keep their schema.
func TestDatastreamArrow_MetaColumnsNil(t *testing.T) {
	e := dsArrowTestEnvNew(t, 8)
	require.NoError(t, e.rs.Push(dsArrowTestRecord(t, e.alloc, e.schema, [][]any{{int64(1), "a"}})))
	e.rs.Close(nil)
	require.NoError(t, e.ds.Start())

	assert.Equal(t, []string{"id", "name"}, e.ds.Columns.Names())

	rec, ok := e.rs.Next()
	require.True(t, ok)
	assert.Equal(t, []string{"id", "name"}, lo.Map(rec.Schema().Fields(), func(f arrow.Field, _ int) string { return f.Name }))
	rec.Release()
}

// dsArrowTestSchema is the two-column (int64, utf8) schema the tests share.
func dsArrowTestSchema() *arrow.Schema {
	return arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
}

func dsArrowTestAppend(b array.Builder, v any) {
	if v == nil {
		b.AppendNull()
		return
	}
	switch f := b.(type) {
	case *array.Int64Builder:
		f.Append(v.(int64))
	case *array.StringBuilder:
		f.Append(v.(string))
	default:
		panic(fmt.Sprintf("dsArrowTestAppend: unsupported builder %T", b))
	}
}

// dsArrowTestRecord builds a record in schema; a nil value becomes null.
func dsArrowTestRecord(t testing.TB, alloc memory.Allocator, schema *arrow.Schema, rows [][]any) arrow.RecordBatch {
	t.Helper()
	b := array.NewRecordBuilder(alloc, schema)
	defer b.Release()
	for _, row := range rows {
		for i, v := range row {
			dsArrowTestAppend(b.Field(i), v)
		}
	}
	return b.NewRecordBatch()
}

// dsArrowTestEnv is an Arrow datastream over a record stream on the fake lane.
// The checked allocator is asserted empty once the test ends, so every record
// the test builds must be consumed or drained.
type dsArrowTestEnv struct {
	alloc  *memory.CheckedAllocator
	schema *arrow.Schema
	rs     *RecordStream
	ds     *Datastream
}

func dsArrowTestEnvNew(t *testing.T, size int) *dsArrowTestEnv {
	t.Helper()
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { alloc.AssertSize(t, 0) })
	ctx := g.NewContext(context.Background())
	t.Cleanup(ctx.Cancel)

	schema := dsArrowTestSchema()
	rs := NewRecordStream(ctx, &openFakeLane{alloc: alloc}, schema, size)
	ds := NewDatastreamArrow(ctx.Ctx, ArrowSchemaToColumns(schema), rs)
	return &dsArrowTestEnv{alloc: alloc, schema: schema, rs: rs, ds: ds}
}

// push builds a one-row record and hands it to the stream.
func (e *dsArrowTestEnv) push(t testing.TB, row ...any) {
	t.Helper()
	require.NoError(t, e.rs.Push(dsArrowTestRecord(t, e.alloc, e.schema, [][]any{row})))
}

// drain takes every record the stream still holds, the way a sink does, and
// releases each one.
func (e *dsArrowTestEnv) drain() {
	for {
		rec, ok := e.rs.Next()
		if !ok {
			return
		}
		rec.Release()
	}
}

// TestDatastreamArrow_Start covers the buffer the sink samples before the
// stream is ready: it is capped at SampleSize, the first record is peeked (not
// consumed), the columns pick up the stream's column_casing, and Count/Bytes
// match the records once they are all taken.
func TestDatastreamArrow_Start(t *testing.T) {
	origSampleSize := SampleSize
	SampleSize = 2
	defer func() { SampleSize = origSampleSize }()

	e := dsArrowTestEnvNew(t, 8)
	e.ds.SetConfig(map[string]string{
		"column_casing": "upper",
		"target_type":   string(dbio.TypeFileLocal),
	})

	recs := []arrow.RecordBatch{
		dsArrowTestRecord(t, e.alloc, e.schema, [][]any{{int64(1), "a"}, {int64(2), "b"}, {int64(3), "c"}}),
		dsArrowTestRecord(t, e.alloc, e.schema, [][]any{{int64(4), nil}}),
	}
	var wantBytes int64
	for _, rec := range recs {
		wantBytes += TotalRecordSize(rec)
		require.NoError(t, e.rs.Push(rec))
	}
	e.rs.Close(nil)

	require.NoError(t, e.ds.Start())
	assert.True(t, e.ds.Ready)
	assert.True(t, e.ds.Inferred, "an arrow stream is always inferred")
	assert.Len(t, e.ds.Buffer, SampleSize, "the buffer holds the first record up to SampleSize")
	assert.Equal(t, []string{"ID", "NAME"}, e.ds.Columns.Names(), "column_casing renames the columns")
	// the sample did not consume the first record
	assert.Equal(t, uint64(0), e.ds.Count)

	e.drain()
	require.NoError(t, e.rs.Err())
	assert.Equal(t, uint64(4), e.ds.Count, "Count is the rows of every record taken")
	assert.Equal(t, uint64(wantBytes), e.ds.Bytes.Load(), "Bytes is the buffer size of every record taken")
}

// TestDatastreamArrow_Empty covers an input that never pushes a record: the
// stream still goes ready and reports zero rows.
func TestDatastreamArrow_Empty(t *testing.T) {
	e := dsArrowTestEnvNew(t, 4)
	e.rs.Close(nil)

	require.NoError(t, e.ds.Start())
	assert.True(t, e.ds.Ready)
	assert.True(t, e.ds.Inferred)
	assert.True(t, e.ds.empty, "no record means an empty stream")
	assert.Empty(t, e.ds.Buffer)
	assert.Equal(t, uint64(0), e.ds.Count)
	assert.Equal(t, uint64(0), e.ds.Bytes.Load())
}

// TestDatastreamArrow_Pause covers pause/unpause on an Arrow stream. The
// bounded record channel is the backpressure, so the producer is held there
// and only a consumer taking a record releases it; the pause flag never
// blocks the caller.
func TestDatastreamArrow_Pause(t *testing.T) {
	e := dsArrowTestEnvNew(t, 1) // one slot: the second push must wait

	require.NoError(t, e.rs.Push(dsArrowTestRecord(t, e.alloc, e.schema, [][]any{{int64(1), "a"}})))

	pushed := make(chan error, 1)
	go func() {
		pushed <- e.rs.Push(dsArrowTestRecord(t, e.alloc, e.schema, [][]any{{int64(2), "b"}}))
	}()

	select {
	case <-pushed:
		t.Fatal("Push completed with the record channel full")
	case <-time.After(50 * time.Millisecond):
	}

	assert.True(t, e.ds.TryPause(), "TryPause always takes on an Arrow stream")
	assert.True(t, e.ds.paused)

	paused := make(chan struct{})
	go func() {
		e.ds.Pause()
		close(paused)
	}()
	select {
	case <-paused:
	case <-time.After(time.Second):
		t.Fatal("Pause blocked on an Arrow stream")
	}

	e.ds.Unpause()
	assert.False(t, e.ds.paused, "Unpause clears the flag")

	select {
	case <-pushed:
		t.Fatal("Unpause does not release the producer; only a consumer does")
	case <-time.After(50 * time.Millisecond):
	}

	rec, ok := e.rs.Next()
	require.True(t, ok)
	rec.Release()
	require.NoError(t, <-pushed, "taking a record releases the producer")

	e.rs.Close(nil)
	e.drain()
	require.NoError(t, e.rs.Err())
}

// TestDatastreamArrow_CloseMidStream covers Close on a stream whose producer
// is still going: everything queued or peeked is released.
func TestDatastreamArrow_CloseMidStream(t *testing.T) {
	e := dsArrowTestEnvNew(t, 8)
	for i := 0; i < 3; i++ {
		e.push(t, int64(i), "x")
	}

	require.NoError(t, e.ds.Start()) // peeks the first record
	rec, ok := e.rs.Next()
	require.True(t, ok)
	rec.Release()

	e.ds.Close()
	e.rs.Close(nil) // producer done; the drain keeps nothing
	assert.Equal(t, 0, e.alloc.CurrentAlloc(), "Close releases every remaining record")
}

// TestDatastreamArrow_RowConsumerGuard covers the two row-path entry points a
// sink must not take on an Arrow stream: they record the wiring bug on the
// stream context instead of panicking.
func TestDatastreamArrow_RowConsumerGuard(t *testing.T) {
	const guard = "arrow lane: row consumer on an Arrow stream"

	e := dsArrowTestEnvNew(t, 2)
	var batch *Batch
	require.NotPanics(t, func() { batch = e.ds.NewBatch(e.ds.Columns) })
	assert.NotNil(t, batch)
	require.ErrorContains(t, e.ds.Context.Err(), guard)

	e2 := dsArrowTestEnvNew(t, 2)
	n := 0
	for range e2.ds.Rows() {
		n++
	}
	assert.Zero(t, n, "Rows yields no row")
	require.ErrorContains(t, e2.ds.Context.Err(), guard)
}

// TestDatastreamArrow_SyncStats covers the stats the dataflow reports for an
// Arrow stream, which never runs the cast pass. TotalCnt and NullCnt must
// match the row path for the same records, and TrackMax must fill Max/LastVal.
func TestDatastreamArrow_SyncStats(t *testing.T) {
	e := dsArrowTestEnvNew(t, 8)
	e.rs.TrackMax(0)

	rows := [][]any{
		{int64(4), "d"},
		{int64(9), nil},
		{int64(2), "b"},
		{int64(7), "a"},
		{nil, nil},
	}
	for _, row := range rows {
		e.push(t, row...)
	}
	e.rs.Close(nil)

	require.NoError(t, e.ds.Start())
	df, err := MakeDataFlow(e.ds)
	require.NoError(t, err)

	e.drain()
	require.NoError(t, e.rs.Err())
	df.SyncStats()

	// reference: the row loop casts every row through ds.Sp.CastRow
	want := NewDatastreamContext(context.Background(), e.ds.Columns.Clone())
	defer want.Close()
	for _, row := range rows {
		want.Sp.CastRow(append([]any(nil), row...), want.Columns)
	}
	wantIdx := want.Columns.FieldMap(true)

	for _, col := range df.Columns {
		wi, ok := wantIdx[strings.ToLower(col.Name)]
		require.True(t, ok, "column %s is in the row path", col.Name)
		wantCs := want.Sp.ColStats()[wi]
		require.NotNil(t, wantCs, "column %s has row-path stats", col.Name)
		assert.Equal(t, wantCs.TotalCnt, col.Stats.TotalCnt, "TotalCnt of %s", col.Name)
		assert.Equal(t, wantCs.NullCnt, col.Stats.NullCnt, "NullCnt of %s", col.Name)
	}

	assert.Equal(t, uint64(len(rows)), df.Count())
	assert.Equal(t, int64(9), df.Columns[0].Stats.Max, "TrackMax fills Max")
	assert.Equal(t, int64(9), df.Columns[0].Stats.LastVal, "TrackMax fills LastVal")
}

// cdcArrowTestFile writes an Arrow IPC file with the given records, one nested
// slice per record, and returns its path. Every record is released: the file is
// the only fixture.
func cdcArrowTestFile(t testing.TB, alloc memory.Allocator, schema *arrow.Schema, records [][][]any) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "cache.arrow")
	file, err := os.Create(path)
	require.NoError(t, err)

	writer, err := ipc.NewFileWriter(file, ipc.WithSchema(schema), ipc.WithAllocator(alloc))
	require.NoError(t, err)

	for _, rows := range records {
		rec := dsArrowTestRecord(t, alloc, schema, rows)
		require.NoError(t, writer.Write(rec))
		rec.Release()
	}

	require.NoError(t, writer.Close())
	require.NoError(t, file.Close())

	return path
}

// cdcArrowTestDamageBody zeroes the record body of an Arrow IPC file and keeps
// its footer, so the schema still reads and the records do not.
func cdcArrowTestDamageBody(t testing.TB, path string) {
	t.Helper()

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Greater(t, len(data), 32)

	// the file ends with the footer size (4 bytes) and the magic (6 bytes);
	// the footer starts right before them
	footerLen := int(binary.LittleEndian.Uint32(data[len(data)-10 : len(data)-6]))
	bodyStart, bodyEnd := len(ipc.Magic)+2, len(data)-10-footerLen
	require.Less(t, bodyStart, bodyEnd, "the test file has no body to damage")

	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	require.NoError(t, err)
	defer file.Close()

	_, err = file.WriteAt(make([]byte, bodyEnd-bodyStart), int64(bodyStart))
	require.NoError(t, err)
}

// cdcArrowTestRows drains the records of the stream the way a sink does and
// returns the rows. Strings are cloned, so the values outlive the records.
func cdcArrowTestRows(t *testing.T, rs *RecordStream) (rows [][]any) {
	t.Helper()

	for {
		rec, ok := rs.Next()
		if !ok {
			break
		}

		for r := range int(rec.NumRows()) {
			row := make([]any, rec.NumCols())
			for c := range int(rec.NumCols()) {
				val := GetValueFromArrowArray(rec.Column(c), r)
				if s, ok := val.(string); ok {
					val = strings.Clone(s)
				}
				row[c] = val
			}
			rows = append(rows, row)
		}

		rec.Release()
	}

	require.NoError(t, rs.Err())
	return rows
}

// TestConsumeArrowRecords_RoundTrip checks the cache-file read: the records
// come through in order, the footer schema is the stream schema, the row and
// byte counts follow, and the datastream closes the file it was given.
func TestConsumeArrowRecords_RoundTrip(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { alloc.AssertSize(t, 0) })

	schema := dsArrowTestSchema()
	path := cdcArrowTestFile(t, alloc, schema, [][][]any{
		{{int64(1), "a"}, {int64(2), nil}, {int64(3), "c"}},
		{{int64(4), "d"}},
	})

	file, err := os.Open(path)
	require.NoError(t, err)

	ds := NewDatastreamContext(context.Background(), nil)
	require.NoError(t, ds.ConsumeArrowRecords(file, &openFakeLane{alloc: alloc}))

	assert.True(t, ds.ArrowOnly)
	assert.Equal(t, []string{"id", "name"}, ds.Columns.Names())
	assert.Equal(t, [][]any{{int64(1), "a"}, {int64(2), nil}, {int64(3), "c"}}, ds.Buffer,
		"the first record is sampled")

	rs := ds.RecordStream()
	require.NotNil(t, rs)
	assert.True(t, rs.Schema.Equal(schema), "the file footer is the stream schema")

	rows := cdcArrowTestRows(t, rs)
	assert.Equal(t, [][]any{
		{int64(1), "a"}, {int64(2), nil}, {int64(3), "c"}, {int64(4), "d"},
	}, rows)
	assert.Equal(t, uint64(4), ds.Count)
	assert.Greater(t, ds.Bytes.Load(), uint64(0))

	ds.Close()

	// the datastream owns the file: the read closed it
	_, err = file.Stat()
	assert.Error(t, err, "the cache file is closed with the datastream")
}

// TestConsumeArrowRecords_Errors checks error propagation: a file that is not
// Arrow fails at open, and a cache file with a damaged body fails on the first
// record, so the datastream reports it instead of hanging or panicking.
func TestConsumeArrowRecords_Errors(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { alloc.AssertSize(t, 0) })
	lane := &openFakeLane{alloc: alloc}

	t.Run("not an arrow file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "cache.arrow")
		require.NoError(t, os.WriteFile(path, []byte("not an arrow file at all"), 0o600))

		file, err := os.Open(path)
		require.NoError(t, err)
		defer file.Close()

		_, err = ArrowIPCFileSchema(file)
		require.Error(t, err)

		ds := NewDatastreamContext(context.Background(), nil)
		err = ds.ConsumeArrowRecords(file, lane)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "could not read arrow file")
	})

	t.Run("damaged record body", func(t *testing.T) {
		path := cdcArrowTestFile(t, alloc, dsArrowTestSchema(), [][][]any{{{int64(1), "a"}}})
		cdcArrowTestDamageBody(t, path)

		file, err := os.Open(path)
		require.NoError(t, err)
		defer file.Close()

		// the footer still reads, so the failure comes from the record
		footer, err := ArrowIPCFileSchema(file)
		require.NoError(t, err)
		require.Equal(t, dsArrowTestSchema().Fields(), footer.Fields())

		ds := NewDatastreamContext(context.Background(), nil)
		err = ds.ConsumeArrowRecords(file, lane)
		require.Error(t, err)
		// g.Error renders the innermost message: the failing record is named
		assert.Contains(t, err.Error(), "arrow record 0")
		assert.Error(t, ds.rs.Err(), "the stream carries the read error")
	})
}

// TestArrowIPCFileSchema_Rewinds checks the footer read the CDC gate uses: it
// reads the schema and rewinds, so the same handle then reads the records.
func TestArrowIPCFileSchema_Rewinds(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { alloc.AssertSize(t, 0) })

	schema := dsArrowTestSchema()
	path := cdcArrowTestFile(t, alloc, schema, [][][]any{{{int64(1), "a"}, {int64(2), nil}}})

	file, err := os.Open(path)
	require.NoError(t, err)
	defer file.Close()

	footer, err := ArrowIPCFileSchema(file)
	require.NoError(t, err)
	require.True(t, footer.Equal(schema))

	ds := NewDatastreamContext(context.Background(), nil)
	require.NoError(t, ds.ConsumeArrowRecords(file, &openFakeLane{alloc: alloc}))
	assert.Equal(t, [][]any{{int64(1), "a"}, {int64(2), nil}}, cdcArrowTestRows(t, ds.RecordStream()))
	ds.Close()
}

func TestDatastreamCollectUntypedColumns(t *testing.T) {
	// like the DuckDB stream: no inference, so the header columns have no type
	var csvData strings.Builder
	csvData.WriteString("name,num\n")
	for i := range 2000 {
		csvData.WriteString(g.F("n%d,%d\n", i, i))
	}

	ds := NewDatastream(nil)
	ds.SetConfig(map[string]string{"header": "true"})
	ds.Inferred = true
	if !assert.NoError(t, ds.ConsumeCsvReader(strings.NewReader(csvData.String()))) {
		return
	}

	data, err := ds.Collect(0)
	if !assert.NoError(t, err) {
		return
	}
	assert.Equal(t, []string{"name", "num"}, data.Columns.Names())
	for _, col := range data.Columns {
		assert.Equal(t, StringType, col.Type, col.Name)
	}
	if assert.Len(t, data.Rows, 2000) {
		assert.Equal(t, []any{"n0", "0"}, data.Rows[0])
		assert.Equal(t, []any{"n1999", "1999"}, data.Rows[1999])
	}
}

// TestDatastreamTransformOncePerRow pauses a running stream. The pause makes
// the row loop run again for the current row, which must not transform the
// row a second time (SLING-330).
func TestDatastreamTransformOncePerRow(t *testing.T) {
	origSampleSize := SampleSize
	SampleSize = 2
	defer func() { SampleSize = origSampleSize }()

	cols := NewColumns(
		Column{Name: "id", Type: BigIntType},
		Column{Name: "created_on", Type: TimestampType},
		Column{Name: "created_bam_date", Type: TimestampType},
	)
	expr := `if(is_null(value), nil, date_add(date_parse(value, "%Y-%m-%d %H:%M:%S"), -7, "hour"))`
	transforms := []map[string]string{{"created_on": expr, "created_bam_date": expr}}

	ts := time.Date(2026, 11, 5, 9, 39, 51, 217538000, time.UTC)
	src := make(chan []any)
	nextFunc := func(it *Iterator) bool {
		row, ok := <-src
		if ok {
			it.Row = row
		}
		return ok
	}

	ds := NewDatastreamIt(context.Background(), cols, nextFunc)
	ds.SetConfig(map[string]string{"transforms": g.Marshal(transforms)})
	ds.Inferred = true

	// the first row has a null, as in the source of SLING-330
	go func() {
		src <- []any{int64(0), ts, nil}
		src <- []any{int64(1), ts, ts}
	}()
	require.NoError(t, ds.Start())

	var rows [][]any
	consumed := make(chan struct{})
	go func() {
		defer close(consumed)
		for row := range ds.Rows() {
			rows = append(rows, row)
		}
	}()

	// the pause lands on the next row that the stream processes
	paused := make(chan struct{})
	go func() {
		ds.Pause()
		close(paused)
	}()
	id := int64(2)
feed:
	for {
		select {
		case <-paused:
			break feed
		case src <- []any{id, ts, ts}:
			id++
		}
	}
	ds.Unpause()
	src <- []any{id, ts, ts}
	close(src)
	<-consumed

	require.NoError(t, ds.Err())
	require.Len(t, rows, int(id)+1)
	assert.Equal(t, TimestampType, ds.Columns[2].Type, "a null in the first row keeps the column type")
	want := ts.Add(-7 * time.Hour)
	for _, row := range rows {
		tVal, err := ds.Sp.CastToTime(row[1])
		require.NoError(t, err, "row %v", row[0])
		assert.True(t, want.Equal(tVal), "created_on of row %v is %v, want %v", row[0], tVal, want)
		if row[0] == int64(0) {
			assert.Nil(t, row[2])
			continue
		}
		tVal, err = ds.Sp.CastToTime(row[2])
		require.NoError(t, err, "row %v", row[0])
		assert.True(t, want.Equal(tVal), "created_bam_date of row %v is %v, want %v", row[0], tVal, want)
	}
}

// TestDatastreamBatchReleasesRows makes many batches whose limit is not a
// multiple of RowChunkSize. The consumed rows and batches must be free for
// the GC while the stream is still alive (SLING-470).
func TestDatastreamBatchReleasesRows(t *testing.T) {
	origSampleSize := SampleSize
	SampleSize = 2
	defer func() { SampleSize = origSampleSize }()

	const total, limit = 200_000, 1000
	cols := NewColumns(
		Column{Name: "id", Type: BigIntType},
		Column{Name: "val", Type: StringType},
	)
	i := 0
	nextFunc := func(it *Iterator) bool {
		if i >= total {
			return false
		}
		it.Row = []any{int64(i), "v"}
		i++
		return true
	}

	ds := NewDatastreamIt(context.Background(), cols, nextFunc)
	ds.Inferred = true
	ds.Sp.Config.BatchLimit = limit
	require.NoError(t, ds.Start())

	var rowRefs []weak.Pointer[any]
	var batchRefs []weak.Pointer[Batch]
	for batch := range ds.BatchChan {
		batchRefs = append(batchRefs, weak.Make(batch))
		for row := range batch.Rows() {
			rowRefs = append(rowRefs, weak.Make(&row[0]))
		}
	}
	require.NoError(t, ds.Err())
	require.Len(t, rowRefs, total)

	runtime.GC()
	runtime.GC()
	aliveRows := lo.CountBy(rowRefs, func(p weak.Pointer[any]) bool { return p.Value() != nil })
	aliveBatches := lo.CountBy(batchRefs, func(p weak.Pointer[Batch]) bool { return p.Value() != nil })
	runtime.KeepAlive(ds)

	t.Logf("batches=%d alive_batches=%d alive_rows=%d", len(batchRefs), aliveBatches, aliveRows)
	assert.Less(t, aliveRows, limit, "consumed rows stay in memory")
	assert.LessOrEqual(t, aliveBatches, 2, "consumed batches stay in memory")
}

// SetBatchLimit can set a limit lower than the rows already in the current batch.
func TestBatchClosesWhenLimitIsBelowCount(t *testing.T) {
	cols := NewColumnsFromFields("a")
	ds := NewDatastream(cols)
	batch := ds.NewBatch(cols)
	for i := range 5 {
		batch.Push([]any{i})
	}
	require.False(t, batch.Closed())

	batch.Limit = 2
	batch.Push([]any{5})
	require.True(t, batch.Closed())
}

func shapeBatch(t *testing.T, src, tgt []string, row []any) (*Batch, []any, error) {
	t.Helper()
	srcCols := NewColumnsFromFields(src...)
	ds := NewDatastream(srcCols)
	batch := ds.NewBatch(srcCols)
	err := batch.Shape(NewColumnsFromFields(tgt...), false)
	for _, f := range batch.transforms {
		row = f(row)
	}
	return batch, row, err
}

func TestBatchShapeReordersWhenLastColumnMatches(t *testing.T) {
	batch, row, err := shapeBatch(t, []string{"a", "b", "c"}, []string{"b", "a", "c"}, []any{1, 2, 3})
	require.NoError(t, err)
	assert.Equal(t, []string{"b", "a", "c"}, batch.Columns.Names())
	assert.Equal(t, []any{2, 1, 3}, row)
}

func TestBatchShapePadsExtraTargetColumns(t *testing.T) {
	batch, row, err := shapeBatch(t, []string{"a", "b"}, []string{"a", "b", "x"}, []any{1, 2})
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b", "x"}, batch.Columns.Names())
	assert.Equal(t, []any{1, 2, nil}, row)
}

func TestBatchShapeSameOrderNoTransform(t *testing.T) {
	batch, row, err := shapeBatch(t, []string{"a", "b"}, []string{"A", "B"}, []any{1, 2})
	require.NoError(t, err)
	assert.Empty(t, batch.transforms)
	assert.Equal(t, []any{1, 2}, row)
}

func TestBatchShapeMissingColumn(t *testing.T) {
	_, _, err := shapeBatch(t, []string{"a", "z"}, []string{"a", "b"}, []any{1, 2})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "column z not found in target columns")
}

// intRowsDatastream returns a started datastream of n integer rows.
func intRowsDatastream(t *testing.T, n int) *Datastream {
	t.Helper()
	cols := NewColumns(Column{Name: "id", Type: BigIntType})
	i := 0
	nextFunc := func(it *Iterator) bool {
		if i >= n {
			return false
		}
		i++
		it.Row = []any{int64(i)}
		return true
	}
	ds := NewDatastreamIt(context.Background(), cols, nextFunc)
	ds.Inferred = true
	require.NoError(t, ds.Start())
	return ds
}

// TestCommitChecksumKeepsColumnStats reads df.Columns while the stream
// processor commits the checksum. SyncStats must still get the checksum.
func TestCommitChecksumKeepsColumnStats(t *testing.T) {
	const total = 3000
	ds := intRowsDatastream(t, total)
	df, err := MakeDataFlow(ds)
	require.NoError(t, err)

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				_ = df.Columns.Types()
			}
		}
	}()

	// df.Collect writes Position into the shared columns: drain instead
	rows := 0
	for range ds.Rows() {
		rows++
	}
	close(stop)
	<-done
	require.NoError(t, ds.Err())
	require.Equal(t, total, rows)

	df.SyncStats()
	want := ds.Sp.ColStats()[0].Checksum
	assert.Equal(t, uint64(total*(total+1)/2), want)
	assert.Equal(t, want, df.Columns[0].Stats.Checksum)
}

// TestDatastreamLimitedConcurrentPush calls Limited while the dataflow
// sets ds.df.
func TestDatastreamLimitedConcurrentPush(t *testing.T) {
	const total = 3000
	ds := intRowsDatastream(t, total)
	df, err := MakeDataFlow(ds)
	require.NoError(t, err)

	for range 100 {
		_ = ds.Limited()
	}

	rows := 0
	for range ds.Rows() {
		rows++
	}
	require.NoError(t, ds.Err())
	assert.Equal(t, total, rows)
	assert.Same(t, df, ds.Df())
	assert.False(t, ds.Limited())
}

// enableStatus turns the status on: publishStats does nothing without it.
func enableStatus(t *testing.T) {
	t.Helper()
	setStatusEnabled(t, true)
}

func setStatusEnabled(t testing.TB, on bool) {
	t.Helper()
	old := StatusEnabled
	StatusEnabled = func() bool { return on }
	t.Cleanup(func() { StatusEnabled = old })
}

// TestDatastreamStatsSnapshotWhileStreaming reads the stats of a running
// stream from another goroutine, while the stream adds a column type change,
// constraint failures and column stats.
func TestDatastreamStatsSnapshotWhileStreaming(t *testing.T) {
	enableStatus(t)
	const total = 50000
	cols := NewColumns(
		Column{Name: "id", Type: BigIntType},
		Column{Name: "name", Type: StringType, Constraint: &ColumnConstraint{
			Expression: "name !~ '000$'",
			EvalFunc:   func(v any) bool { return !strings.HasSuffix(cast.ToString(v), "000") },
		}},
		Column{Name: "v", Type: BigIntType},
	)
	i := 0
	ds := NewDatastreamIt(context.Background(), cols, func(it *Iterator) bool {
		if i >= total {
			return false
		}
		i++
		v := any(int64(i))
		if i == total/2 {
			v = "abc" // changes the column type mid-stream
		}
		it.Row = []any{int64(i), fmt.Sprintf("n%d", i), v}
		return true
	})
	require.NoError(t, ds.Start())
	df, err := MakeDataFlow(ds)
	require.NoError(t, err)

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				snap := df.StatsSnapshot()
				_ = df.Count()
				_, _ = df.Bytes()
				_ = g.Marshal(snap)
			}
		}
	}()

	// df.Collect writes Position into the shared columns: drain instead
	rows := 0
	for range ds.Rows() {
		rows++
	}
	close(stop)
	<-done
	require.NoError(t, ds.Err())
	require.Equal(t, total, rows)

	snaps := df.StatsSnapshot()
	require.Len(t, snaps, 1)
	snap := snaps[0]
	assert.Equal(t, uint64(total), snap.Count)
	require.Len(t, snap.Columns, 3)
	assert.Equal(t, ds.Sp.ColStats()[0].TotalCnt, snap.Columns[0].Stats.TotalCnt)
	assert.Greater(t, snap.Columns[0].Stats.TotalCnt, int64(0))
	assert.True(t, snap.Columns[2].Type.IsString(), "type is %s", snap.Columns[2].Type)
	require.NotNil(t, snap.Columns[1].Constraint)
	assert.NotSame(t, ds.Columns[1].Constraint, snap.Columns[1].Constraint)
	assert.Equal(t, ds.Columns[1].Constraint.FailCnt, snap.Columns[1].Constraint.FailCnt)
	assert.Greater(t, snap.Columns[1].Constraint.FailCnt, uint64(0))
}

// TestDatastreamStatsSnapshotBeforeRows checks the copy at SetReady.
func TestDatastreamStatsSnapshotBeforeRows(t *testing.T) {
	newDs := func() *Datastream {
		cols := NewColumns(Column{Name: "id", Type: BigIntType}, Column{Name: "name", Type: StringType})
		i := 0
		ds := NewDatastreamIt(context.Background(), cols, func(it *Iterator) bool {
			if i >= 3 {
				return false
			}
			i++
			it.Row = []any{int64(i), "a"}
			return true
		})
		ds.SetMetadata(`{"stream_url": {"key": "url", "value": "file://a.csv"}}`)
		return ds
	}

	t.Run("with status url", func(t *testing.T) {
		enableStatus(t)
		ds := newDs()
		require.NoError(t, ds.Start())

		// no row is read yet
		snap := ds.StatsSnapshot()
		assert.Equal(t, ds.ID, snap.ID)
		assert.Equal(t, "file://a.csv", snap.URI)
		assert.Equal(t, []string{"id", "name"}, snap.Columns.Names()[:2])

		// the stream ends before the columns change
		for range ds.Rows() {
		}
		require.NoError(t, ds.Err())
		ds.Columns[0].Name = "changed"
		assert.Equal(t, "id", snap.Columns[0].Name)
		assert.Equal(t, "id", ds.StatsSnapshot().Columns[0].Name)
	})

	t.Run("without status url", func(t *testing.T) {
		setStatusEnabled(t, false)

		ds := newDs()
		require.NoError(t, ds.Start())
		snap := ds.StatsSnapshot()
		assert.Equal(t, ds.ID, snap.ID)
		assert.Nil(t, snap.Columns)
		for range ds.Rows() {
		}
	})
}

// The consumer sets key metadata on a copy of the stream columns (writeToDb ->
// Table.SetKeys) while the producer copies them for the stats. The copy shares
// the Metadata map with the stream columns.
func TestDeepCloneConcurrentSetMetadata(t *testing.T) {
	cols := NewColumns(Column{Name: "id", Type: BigIntType, Metadata: map[string]string{"a": "1"}})
	tgtCols := NewColumns(cols...)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 2000 {
			tgtCols.SetMetadata(UpdateKey.MetadataKey()+cast.ToString(i%50), "source", "id")
		}
	}()
	for {
		select {
		case <-done:
			assert.Equal(t, "source", cols.deepClone()[0].Metadata[UpdateKey.MetadataKey()+"0"])
			return
		default:
			_ = cols.deepClone()
		}
	}
}

// BenchmarkDatastreamStartRows runs rows through Start, MakeDataFlow and
// ds.Rows, without and with a status URL. With a status URL, a reader takes
// df.StatsSnapshot every 10 ms, like the status ticker.
func BenchmarkDatastreamMergeDataflow(b *testing.B) {
	const total = 300000
	b.ReportAllocs()
	for range b.N {
		cols := NewColumns(Column{Name: "id", Type: BigIntType}, Column{Name: "name", Type: StringType})
		var sources []*Datastream
		for range 2 {
			i := 0
			ds := NewDatastreamIt(context.Background(), cols.Clone(), func(it *Iterator) bool {
				if i >= total/2 {
					return false
				}
				i++
				it.Row = []any{int64(i), "abc"}
				return true
			})
			ds.Inferred = true
			if err := ds.Start(); err != nil {
				b.Fatal(err)
			}
			sources = append(sources, ds)
		}
		df, err := MakeDataFlow(sources...)
		if err != nil {
			b.Fatal(err)
		}
		dsN := MergeDataflow(df)
		n := 0
		for range dsN.Rows() {
			n++
		}
		if n != total {
			b.Fatalf("got %d rows", n)
		}
	}
}

func BenchmarkDatastreamStartRows(b *testing.B) {
	const total = 300000
	run := func(b *testing.B, withStatus bool) {
		setStatusEnabled(b, withStatus)
		b.ReportAllocs()

		for range b.N {
			cols := NewColumns(Column{Name: "id", Type: BigIntType}, Column{Name: "name", Type: StringType})
			i := 0
			ds := NewDatastreamIt(context.Background(), cols, func(it *Iterator) bool {
				if i >= total {
					return false
				}
				i++
				it.Row = []any{int64(i), "abc"}
				return true
			})
			if err := ds.Start(); err != nil {
				b.Fatal(err)
			}
			df, err := MakeDataFlow(ds)
			if err != nil {
				b.Fatal(err)
			}

			stop := make(chan struct{})
			done := make(chan struct{})
			go func() {
				defer close(done)
				if !withStatus {
					return
				}
				tick := time.NewTicker(10 * time.Millisecond)
				defer tick.Stop()
				for {
					select {
					case <-stop:
						return
					case <-tick.C:
						_ = df.StatsSnapshot()
					}
				}
			}()

			rows := 0
			for range ds.Rows() {
				rows++
			}
			close(stop)
			<-done
			if rows != total {
				b.Fatalf("got %d rows, want %d", rows, total)
			}
		}
	}

	b.Run("status_url_empty", func(b *testing.B) { run(b, false) })
	b.Run("status_url_set", func(b *testing.B) { run(b, true) })
}

// writeArrowFileTestRows writes rows (id, name) to an Arrow IPC file with the
// zstd writer of the CDC cache, in batches of 10000 rows.
func writeArrowFileTestRows(t testing.TB, path string, rows int) {
	t.Helper()

	file, err := os.Create(path)
	require.NoError(t, err)
	defer file.Close()

	cols := NewColumns(
		Column{Name: "id", Type: BigIntType},
		Column{Name: "name", Type: StringType},
	)
	writer, err := NewArrowWriter(file, cols, ipc.WithZstd())
	require.NoError(t, err)
	for i := range rows {
		require.NoError(t, writer.WriteRow([]any{int64(i), fmt.Sprintf("n%d", i)}))
	}
	require.NoError(t, writer.Close())
}

func TestDatastreamArrowFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cache.arrow")
	writeArrowFileTestRows(t, path, 25000) // 3 batches

	t.Run("holds the footer and no records", func(t *testing.T) {
		ds := NewDatastreamContext(context.Background(), nil)
		require.NoError(t, ds.ConsumeArrowFile(path, 25000))

		assert.Equal(t, []string{"id", "name"}, ds.Columns.Names())
		assert.True(t, ds.ArrowOnly)
		assert.True(t, ds.Ready)
		assert.Nil(t, ds.RecordStream())
		assert.Empty(t, ds.Buffer)
		assert.False(t, ds.empty, "the file has rows")

		file := ds.ArrowFile()
		require.NotNil(t, file)
		assert.Equal(t, path, file.Path)
		assert.EqualValues(t, 25000, file.Rows)
		assert.Greater(t, file.Size, int64(0))
		assert.Equal(t, 2, file.Schema.NumFields())

		df, err := MakeDataFlow(ds)
		require.NoError(t, err)
		files := df.ArrowFiles()
		require.Len(t, files, 1)
		assert.EqualValues(t, 25000, files[0].Rows)

		files[0].MarkLoaded(25000)
		assert.EqualValues(t, 25000, df.Count())
		assert.EqualValues(t, files[0].Size, ds.Bytes.Load())
		assert.True(t, ds.IsClosed())

		df.SyncStats()
		assert.EqualValues(t, 25000, df.Columns[0].Stats.TotalCnt)
	})

	t.Run("the stream format is refused", func(t *testing.T) {
		streamPath := filepath.Join(dir, "stream.arrow")
		file, err := os.Create(streamPath)
		require.NoError(t, err)
		schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
		writer := ipc.NewWriter(file, ipc.WithSchema(schema))
		require.NoError(t, writer.Close())
		require.NoError(t, file.Close())

		ds := NewDatastreamContext(context.Background(), nil)
		err = ds.ConsumeArrowFile(streamPath, -1)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "is not the IPC file format")
	})

	t.Run("a missing file is an error", func(t *testing.T) {
		ds := NewDatastreamContext(context.Background(), nil)
		err := ds.ConsumeArrowFile(filepath.Join(dir, "missing.arrow"), -1)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "could not open arrow file")
	})

	t.Run("a mixed dataflow has no files", func(t *testing.T) {
		fileDs := NewDatastreamContext(context.Background(), nil)
		require.NoError(t, fileDs.ConsumeArrowFile(path, 25000))

		rowDs := NewDatastreamContext(context.Background(), NewColumns(Column{Name: "id", Type: BigIntType}))
		df := NewDataflow()
		df.Streams = []*Datastream{fileDs, rowDs}
		assert.Nil(t, df.ArrowFiles())

		df.Streams = []*Datastream{rowDs}
		assert.Nil(t, df.ArrowFiles())
	})
}
