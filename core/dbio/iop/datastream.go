package iop

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/xml"
	"io"
	"iter"
	"os"
	"path"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	arrowCompress "github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/flarco/g"
	"github.com/flarco/g/csv"
	"github.com/flarco/g/json"
	jit "github.com/json-iterator/go"
	parquet "github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress"
	"github.com/segmentio/ksuid"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/env"
	"golang.org/x/text/transform"

	"github.com/samber/lo"
	"github.com/shopspring/decimal"
	"github.com/spf13/cast"
	"github.com/twpayne/go-geom/encoding/ewkb"
	"github.com/twpayne/go-geom/encoding/geojson"
	"github.com/twpayne/go-geom/encoding/wkb"
)

var (
	jsoniter = jit.ConfigCompatibleWithStandardLibrary
)

// Datastream is a stream of rows
type Datastream struct {
	Columns       Columns
	Buffer        [][]any
	BatchChan     chan *Batch
	CurrentBatch  *Batch
	batchCount    int    // batches made, and next batch id
	Count         uint64 // rows taken by the consumer
	pushed        uint64 // rows pushed by the producer
	Context       *g.Context
	Ready         bool
	Bytes         atomic.Uint64
	Sp            *StreamProcessor
	SafeInference bool
	SchemaOnly    bool
	NoDebug       bool
	Inferred      bool
	deferFuncs    []func()
	closed        atomic.Bool
	empty         bool
	it            *Iterator
	config        StreamConfig
	df            atomic.Pointer[Dataflow]
	bwOn          bool                         // SLING_PROCESS_BW
	bwTypes       atomic.Pointer[[]ColumnType] // copy of the column types for rowBytes
	readyChn      chan struct{}
	readyBuffer   [][]any // the Buffer at SetReady: Close can clear Buffer before the dataflow reads it
	schemaChgChan chan schemaChg
	ID            string
	Metadata      Metadata // map of column name to metadata type
	paused        bool
	pauseChan     chan struct{}
	unpauseChan   chan struct{}

	stats       atomic.Pointer[DatastreamStats] // last published copy
	statsWanted atomic.Bool                     // a reader asks for a new copy

	// Arrow mode: the stream carries arrow records instead of rows. Set at
	// creation by the arrow lane gate; never changes after Start.
	rs        *RecordStream
	ArrowOnly bool
	arrowFile *ArrowFile // a local file that the sink loads by itself
}

// ArrowFile is a local Arrow IPC file (file format) that a sink may load by
// itself. Rows is the count the producer knows, -1 when unknown. Size is the
// bytes on disk.
type ArrowFile struct {
	Path   string
	Schema *arrow.Schema
	Rows   int64
	Size   int64

	ds *Datastream
}

// MarkLoaded tells the datastream of the file that the sink loaded it.
func (f *ArrowFile) MarkLoaded(rows int64) {
	if f.ds != nil {
		f.ds.MarkArrowFileLoaded(rows)
	}
}

// DatastreamStats is a copy of the stream stats. It is read-only: nobody
// changes a value after it is published.
type DatastreamStats struct {
	ID      string
	URI     string
	Columns Columns
	Count   uint64
}

type schemaChg struct {
	ChangedIndex int
	ChangedType  ColumnType
	Added        bool
	AddedCols    Columns
}

type FileStreamConfig struct {
	Limit            int               `json:"limit"`
	Select           []string          `json:"select"`
	SQL              string            `json:"sql"`
	Format           dbio.FileType     `json:"format"`
	IncrementalKey   string            `json:"incremental_key"`
	IncrementalValue string            `json:"incremental_value"`
	FileSelect       []string          `json:"file_select"`     // a list of files to include.
	DuckDBFilename   bool              `json:"duckdb_filename"` // stream URL
	SchemaOnly       bool              `json:"schema_only"`
	Props            map[string]string `json:"props"`
}

// AddsFilenameColumn tells whether the scan query appends a filename column,
// which becomes _sling_stream_url. A custom sql must ask for it with the
// {filename_expr} placeholder, otherwise its own last column is the last one.
func (sc *FileStreamConfig) AddsFilenameColumn() bool {
	if !sc.DuckDBFilename {
		return false
	}
	if sc.SQL != "" {
		return strings.Contains(sc.SQL, "{filename_expr}")
	}
	return true
}

func (sc *FileStreamConfig) ShouldUseDuckDB() bool {
	if !env.UseDuckDbCompute() {
		return false
	}
	return g.In(sc.Format, dbio.FileTypeIceberg, dbio.FileTypeDelta) || sc.SQL != ""
}

func (sc *FileStreamConfig) GetProp(key string) string {
	if sc.Props == nil {
		sc.Props = map[string]string{}
	}
	return sc.Props[key]
}

func (sc *FileStreamConfig) SetProp(key, val string) {
	if sc.Props == nil {
		sc.Props = map[string]string{}
	}
	sc.Props[key] = val
}

type KeyValue struct {
	Key   string `json:"key"`
	Value any    `json:"value"`
}

type Metadata struct {
	StreamURL KeyValue `json:"stream_url"`
	SyncedAt  KeyValue `json:"synced_at"`
	SyncedOp  KeyValue `json:"synced_op"`
	SyncedSeq KeyValue `json:"synced_seq"`
	RowNum    KeyValue `json:"row_num"`
	RowID     KeyValue `json:"row_id"`
	ExecID    KeyValue `json:"exec_id"`
}

// AsMap return as map
func (m *Metadata) AsMap() map[string]any {
	m0 := g.M()
	g.JSONConvert(m, &m0)
	return m0
}

// Iterator is the row provider for a datastream
type Iterator struct {
	Row          []any
	Reprocess    chan []any
	IsCasted     bool
	RowIsCasted  bool
	Counter      uint64
	StreamRowNum uint64
	Context      *g.Context
	Closed       bool
	ds           *Datastream
	dsBufferI    int // -1 means ds is not buffered
	nextFunc     func(it *Iterator) bool
	limitCnt     uint64 // to not check for df limit each cycle

	prevStreamURL  any
	dsBufferStream []string

	incrementalVal  any
	incrementalCol  string
	incrementalColI int
}

// NewDatastream return a new datastream
func NewDatastream(columns Columns) (ds *Datastream) {
	return NewDatastreamContext(context.Background(), columns)
}

// NewDatastreamIt with it
func NewDatastreamIt(ctx context.Context, columns Columns, nextFunc func(it *Iterator) bool) (ds *Datastream) {
	ds = NewDatastreamContext(ctx, columns)
	ds.it = ds.NewIterator(columns, nextFunc)
	return
}

func (ds *Datastream) NewIterator(columns Columns, nextFunc func(it *Iterator) bool) *Iterator {
	it := &Iterator{
		Row:             make([]any, len(columns)),
		Reprocess:       make(chan []any, 1), // for reprocessing row
		nextFunc:        nextFunc,
		Context:         ds.Context,
		ds:              ds,
		dsBufferI:       -1,
		incrementalColI: -1,
	}

	if ds.config.Map["sling_incremental_col"] != "" {
		it.incrementalCol = ds.config.Map["sling_incremental_col"]
	}
	if ds.config.Map["sling_incremental_val"] != "" {
		it.incrementalVal = ds.config.Map["sling_incremental_val"]
	}

	return it
}

// NewDatastreamContext return a new datastream
func NewDatastreamContext(ctx context.Context, columns Columns) (ds *Datastream) {

	ds = &Datastream{
		ID:            g.NewTsID("ds"),
		BatchChan:     make(chan *Batch, 1000),
		Buffer:        make([][]any, 0, SampleSize),
		Columns:       columns,
		Context:       g.NewContext(ctx),
		Sp:            NewStreamProcessor(),
		config:        StreamConfig{EmptyAsNull: true, Header: true},
		deferFuncs:    []func(){},
		bwOn:          bwEnabled(),
		readyChn:      make(chan struct{}, 1),
		schemaChgChan: make(chan schemaChg, 1000),
		pauseChan:     make(chan struct{}),
		unpauseChan:   make(chan struct{}),
	}
	ds.Sp.ds = ds
	ds.it = ds.NewIterator(columns, func(it *Iterator) bool { return false })
	ds.publishBwTypes()

	return
}

func (ds *Datastream) Df() *Dataflow {
	return ds.df.Load()
}

func (ds *Datastream) setDf(df *Dataflow) {
	ds.df.Store(df)
}

// NewDatastreamArrow returns a datastream that carries arrow records instead
// of rows. The sink pulls the records from the RecordStream; the row
// machinery (Batch, the iterator loop) never starts.
//
// The caller must set ds.Columns to the Sling columns derived from rs.Schema
// before Start, or pass them here.
func NewDatastreamArrow(ctx context.Context, columns Columns, rs *RecordStream) *Datastream {
	ds := NewDatastreamContext(ctx, columns)
	ds.rs = rs
	ds.ArrowOnly = true
	ds.Inferred = true

	if rs != nil {
		if len(columns) == 0 {
			ds.Columns = rs.Columns
		}
		rs.SetOnTake(func(rec arrow.RecordBatch) {
			// the sink goroutine takes the record while the run goroutine may
			// read the count (Dataflow.Count, progress), so it is atomic
			atomic.AddUint64(&ds.Count, uint64(rec.NumRows()))
			ds.Bytes.Add(uint64(TotalRecordSize(rec)))
		})
	}

	return ds
}

// RecordStream returns the arrow stream of an Arrow datastream, nil otherwise.
func (ds *Datastream) RecordStream() *RecordStream {
	return ds.rs
}

// setArrowStream puts the datastream in Arrow mode on the given record stream.
// The datastream counts rows and bytes as the sink takes each record.
func (ds *Datastream) setArrowStream(rs *RecordStream) {
	ds.rs = rs
	ds.ArrowOnly = true
	ds.Inferred = true
	if len(rs.Columns) > 0 {
		ds.Columns = rs.Columns
	}
	rs.SetOnTake(func(rec arrow.RecordBatch) {
		// the sink goroutine takes the record while the run goroutine may read
		// the count (Dataflow.Count, progress), so it is atomic
		atomic.AddUint64(&ds.Count, uint64(rec.NumRows()))
		ds.Bytes.Add(uint64(TotalRecordSize(rec)))
	})
}

// refreshArrowTypes copies the post-transform column types of the record
// stream onto the datastream columns. Names and metadata stay as set.
func (ds *Datastream) refreshArrowTypes() {
	if ds.rs == nil {
		return
	}
	cols := ds.rs.Columns
	if len(cols) != len(ds.Columns) {
		return
	}
	for i := range cols {
		if cols[i].Type != "" {
			ds.Columns[i].Type = cols[i].Type
		}
	}
}

// setArrowMetaColumns makes the record stream append the metadata columns to
// every record, so the sample, the DDL and the type map see them, as they do
// on the row path. It runs once, before the transforms.
func (ds *Datastream) setArrowMetaColumns() error {
	if len(ds.rs.root().metaCols) > 0 {
		return nil // metaColumnValues renames a key that is taken
	}
	if metaCols := ds.metaColumnValues(); len(metaCols) > 0 {
		if err := ds.rs.SetMetaColumns(metaCols); err != nil {
			return err
		}
		ds.Columns = ds.rs.Columns
	}
	return nil
}

// SetArrowTransform sets the source transforms on the record stream of an
// Arrow datastream, after its metadata columns, so a stage can address them.
// Call it before Start.
func (ds *Datastream) SetArrowTransform(stages []map[string]string) error {
	if ds.rs == nil {
		return g.Error("arrow lane: datastream has no record stream")
	}
	if err := ds.setArrowMetaColumns(); err != nil {
		return err
	}
	return ds.rs.SetTransform(stages, ds.Sp)
}

// startArrow readies an Arrow datastream: it applies the column casing, takes
// the sample rows from the first record, and sets the stream ready. There is
// no goroutine; the sink pulls from ds.rs.
func (ds *Datastream) startArrow() (err error) {
	if ds.rs == nil && ds.arrowFile != nil {
		// the sink loads the file: no record is read here, and the file has rows
		if len(ds.metaColumnValues()) > 0 {
			return g.Error("arrow file: metadata columns need a record stream")
		}
		ds.Buffer = [][]any{}
		ds.SetReady()
		return nil
	}

	if ds.rs == nil {
		return g.Error("arrow lane: datastream has no record stream")
	}

	if err = ds.setArrowMetaColumns(); err != nil {
		return err
	}

	// Apply the column spec and casing to the Sling columns. The sink's
	// Project renames the record fields, so this is a schema step only.
	if len(ds.Sp.Config.Columns) > 0 || !ds.config.ColumnCasing.IsEmpty() {
		ds.Columns = ds.Columns.Coerce(ds.Sp.Config.Columns, true, ds.config.ColumnCasing, ds.config.TargetType)
	}

	rows := ds.rs.SampleRows(SampleSize)
	if len(rows) == 0 && ds.rs.Err() != nil {
		return g.Error(ds.rs.Err(), "could not read the first arrow record")
	}

	// a lane transform can change a column type, and the DDL, the sample
	// checks and the type map read ds.Columns
	ds.refreshArrowTypes()

	ds.Buffer = rows
	if len(rows) == 0 {
		ds.SetEmpty()
	}

	ds.Inferred = true
	ds.SetReady()

	return nil
}

// UnreadRows is the number of rows that the producer sent and no consumer read.
// An Arrow stream counts only the rows read, so it has none.
func (ds *Datastream) UnreadRows() uint64 {
	pushed, read := atomic.LoadUint64(&ds.pushed), atomic.LoadUint64(&ds.Count)
	return pushed - min(pushed, read)
}

func (ds *Datastream) Limited(limit ...int) bool {
	count := max(atomic.LoadUint64(&ds.pushed), atomic.LoadUint64(&ds.Count))
	if len(limit) > 0 && count >= uint64(limit[0]) {
		return true
	}
	df := ds.Df()
	if df == nil || df.Limit == 0 {
		return false
	}
	return count >= df.Limit
}

func bwEnabled() bool {
	if val := os.Getenv("SLING_PROCESS_BW"); val != "" {
		return cast.ToBool(val)
	}
	return true
}

// publishBwTypes stores a copy of the column types for rowBytes. The dataflow
// changes ds.Columns from another goroutine than the producer, so rowBytes
// reads only this copy. Call it after each change of ds.Columns.
func (ds *Datastream) publishBwTypes() {
	if !ds.bwOn {
		return
	}
	types := make([]ColumnType, len(ds.Columns))
	for i, col := range ds.Columns {
		types[i] = col.Type
	}
	ds.bwTypes.Store(&types)
}

// rowBytes returns the CSV-text size of a row. It follows the masks of the
// old bytes counter (column type first, then the value). Call it before the
// consumer can change the row.
func (ds *Datastream) rowBytes(row []any) uint64 {
	var buf [64]byte
	var total uint64
	boolAsInt := ds.Sp.Config.BoolAsInt
	var types []ColumnType
	if p := ds.bwTypes.Load(); p != nil {
		types = *p
	}

	for i, val := range row {
		total++ // delimiter
		if val == nil {
			continue
		}

		var typ ColumnType
		if i < len(types) {
			typ = types[i]
		} else if _, ok := val.(time.Time); ok {
			typ = DatetimeType
		}

		switch {
		case boolAsInt && typ.IsBool():
			total++
		case typ.IsDecimal() || typ.IsFloat():
			if _, ok := val.(decimal.Decimal); ok {
				total += 8
			} else {
				total += uint64(valueLen(val, buf[:0]))
			}
		case typ.IsDate():
			total += 10
		case typ.IsDatetime():
			total += 30
		default:
			total += uint64(valueLen(val, buf[:0]))
		}
	}

	// a value that points to a wrong address gives a huge length. > 8 GB is suspicious
	if total >= 8000000000 {
		return 0
	}
	return total
}

// valueLen returns len(cast.ToString(val)) without an allocation for the
// common types. buf is scratch space.
func valueLen(val any, buf []byte) int {
	switch v := val.(type) {
	case string:
		return len(v)
	case []byte:
		return len(v)
	case bool:
		if v {
			return 4
		}
		return 5
	case int:
		return len(strconv.AppendInt(buf, int64(v), 10))
	case int8:
		return len(strconv.AppendInt(buf, int64(v), 10))
	case int16:
		return len(strconv.AppendInt(buf, int64(v), 10))
	case int32:
		return len(strconv.AppendInt(buf, int64(v), 10))
	case int64:
		return len(strconv.AppendInt(buf, v, 10))
	case uint:
		return len(strconv.AppendUint(buf, uint64(v), 10))
	case uint8:
		return len(strconv.AppendUint(buf, uint64(v), 10))
	case uint16:
		return len(strconv.AppendUint(buf, uint64(v), 10))
	case uint32:
		return len(strconv.AppendUint(buf, uint64(v), 10))
	case uint64:
		return len(strconv.AppendUint(buf, v, 10))
	case float64:
		return len(strconv.AppendFloat(buf, v, 'f', -1, 64))
	case float32:
		return len(strconv.AppendFloat(buf, float64(v), 'f', -1, 32))
	default:
		return len(cast.ToString(val))
	}
}

// DrainReprocess returns any row that was sent to the Reprocess channel
// during a pause/unpause cycle but was not consumed (e.g., for push-based
// streams that have no ds.Start() iterator loop). Returns nil if empty.
func (ds *Datastream) DrainReprocess() []any {
	select {
	case row := <-ds.it.Reprocess:
		return row
	default:
		return nil
	}
}

// SetReady sets the ds.ready
func (ds *Datastream) SetReady() {
	if !ds.Ready {
		ds.publishStats()
		ds.Ready = true
		ds.readyBuffer = ds.Buffer
		go func() { ds.readyChn <- struct{}{} }()
	}
}

// StatusEnabled reports whether a status URL is set. The private build
// replaces it, because the public env package has no status URL.
var StatusEnabled = func() bool { return false }

// publishStats stores a copy of the columns and column stats. Call it only on
// the producer goroutine, or before the stream is shared. It does nothing
// without a status URL.
func (ds *Datastream) publishStats() {
	if !StatusEnabled() {
		return
	}
	ds.statsWanted.Store(false) // first, so a request during the build is kept

	st := &DatastreamStats{
		ID:      ds.ID,
		URI:     cast.ToString(ds.Metadata.StreamURL.Value),
		Columns: ds.Columns.deepClone(),
	}
	if ds.Sp != nil {
		colStats := ds.Sp.colStatsCopy()
		for j := range st.Columns {
			if cs, ok := colStats[j]; ok {
				st.Columns[j].Stats = cs
			}
		}
	}
	ds.stats.Store(st)
}

// StatsSnapshot returns the last published stats and asks for a new copy.
// It is safe on any goroutine. The caller must not change Columns.
func (ds *Datastream) StatsSnapshot() DatastreamStats {
	ds.statsWanted.Store(true)
	st := DatastreamStats{ID: ds.ID}
	if p := ds.stats.Load(); p != nil {
		st = *p
	}
	st.Count = atomic.LoadUint64(&ds.Count)
	return st
}

// SetEmpty sets the ds.Rows channel as empty
func (ds *Datastream) SetEmpty() {
	ds.empty = true
}

// SetConfig sets the ds.config values
func (ds *Datastream) SetConfig(configMap map[string]string) {
	// lower the keys
	for _, k := range lo.Keys(configMap) {
		configMap[strings.ToLower(k)] = configMap[k]
	}
	ds.Sp.SetConfig(configMap)
	ds.config = ds.Sp.Config

	// set metadata
	if metadata, ok := configMap["metadata"]; ok {
		ds.SetMetadata(metadata)
	}

	// parse constraint func after unmarshal
	for i := range ds.Columns {
		if ds.Columns[i].Constraint != nil {
			ds.Columns[i].Constraint.parse()
		}
	}
}

// GetConfig get config
func (ds *Datastream) GetConfig() (configMap map[string]string) {
	// lower the keys
	configMapI := g.M()
	g.JSONConvert(ds.Sp.Config, &configMapI)
	return g.CastToMapString(configMapI)
}

// CastRowToString returns the row as string casted
func (ds *Datastream) CastRowToString(row []any) []string {
	rowStr := make([]string, len(row))
	for i, val := range row {
		rowStr[i] = ds.Sp.CastToStringCSV(i, val, ds.Columns[i].Type)
	}
	return rowStr
}

// Push return the fields of the Data
func (ds *Datastream) Push(row []any) {
	batch := ds.LatestBatch()

	if batch == nil {
		batch = ds.NewBatch(ds.Columns)
	}

	batch.Push(row)
}

// IsClosed is true is ds is closed
func (ds *Datastream) IsClosed() bool {
	return ds.closed.Load()
}

// WaitReady waits until datastream is ready
func (ds *Datastream) WaitReady() error {
	if ds.Ready {
		return ds.Context.Err()
	}

	select {
	case <-ds.readyChn:
		return ds.Context.Err()
	case <-ds.Context.Ctx.Done():
		return ds.Context.Err()
	}
}

// Defer runs a given function as close of Datastream
func (ds *Datastream) Defer(f func()) {
	ds.deferFuncs = append(ds.deferFuncs, f)

	if ds.IsClosed() { // mutex?
		for _, f := range ds.deferFuncs {
			f()
		}
	}
}

// Close closes the datastream
func (ds *Datastream) Close() {
	if ds.rs != nil {
		ds.rs.Drain()
	}

	ds.Context.Lock()

	if !ds.IsClosed() {
		close(ds.BatchChan)

		if batch := ds.LatestBatch(); batch != nil {
			batch.Close()
		}

	loop:
		for {
			select {
			case <-ds.pauseChan:
				<-ds.unpauseChan // wait for unpause
			case <-ds.schemaChgChan:
			default:
				break loop
			}
		}

		for _, f := range ds.deferFuncs {
			f()
		}

		if ds.Sp.unrecognizedDate != "" {
			g.Warn("unrecognized date format (%s)", ds.Sp.unrecognizedDate)
		}

		ds.Buffer = nil // clear buffer
	}
	if ds.it != nil {
		ds.it.close()
	}
	ds.closed.Store(true)
	ds.Context.Unlock()
}

// SetColumns sets the columns
func (ds *Datastream) AddColumns(newCols Columns, overwrite bool) (added Columns) {
	// apply column casing
	if casing := ds.config.ColumnCasing; !casing.IsEmpty() {
		newCols = casing.ApplyColumns(newCols, ds.config.TargetType)
	}

	mergedCols, colsAdded, colsChanged := ds.Columns.Merge(newCols, overwrite)
	ds.Columns = mergedCols.ValidateNames(ds.Sp.Config.TargetType)
	ds.publishBwTypes()
	added = colsAdded.AddedCols

	ds.schemaChgChan <- colsAdded
	for _, change := range colsChanged {
		ds.schemaChgChan <- change
	}

	return added
}

// ChangeColumn applies a column type change
func (ds *Datastream) ChangeColumn(i int, newType ColumnType) {
	if ds == nil {
		return
	}

	oldType := ds.Columns[i].Type

	switch {
	// case ds.Columns[i].Sourced:
	// 	return
	case oldType == newType:
		return
	case oldType == TextType && newType == StringType:
		return
	}

	g.Debug("column type change for %s (%s to %s)", ds.Columns[i].Name, oldType, newType)
	setChangedType(&ds.Columns[i], newType)
	ds.publishBwTypes()
	ds.schemaChgChan <- schemaChg{ChangedIndex: i, ChangedType: newType}
}

func setChangedType(col *Column, newType ColumnType) {
	oldType := col.Type
	// make type sticky
	nonStringToString := oldType != StringType && newType == StringType
	intToDecimal := oldType.IsInteger() && newType == DecimalType
	if nonStringToString || intToDecimal {
		col.Sourced = true
	}
	col.Type = newType
}

// GetFields return the fields of the Data
func (ds *Datastream) GetFields(args ...bool) []string {
	lower := false
	cleanUp := false
	if len(args) > 1 {
		lower = args[0]
		cleanUp = args[1]
	} else if len(args) > 0 {
		lower = args[0]
	}
	fields := make([]string, len(ds.Columns))

	for j, column := range ds.Columns {
		field := column.Name

		if lower {
			field = strings.ToLower(column.Name)
		}
		if cleanUp {
			field = CleanName(field) // clean up
		}

		fields[j] = field
	}

	return fields
}

func (ds *Datastream) SetIterator(it *Iterator) {
	ds.it = it
}

func (ds *Datastream) transformReader(reader io.Reader) (newReader io.Reader, decoded bool) {

	matchReader := func(encoding string) (r io.Reader) {
		switch encoding {
		case TransformDecodeLatin1.Name:
			r = transform.NewReader(reader, ds.Sp.transformers.DecodeISO8859_1)
		case TransformDecodeLatin5.Name:
			r = transform.NewReader(reader, ds.Sp.transformers.DecodeISO8859_5)
		case TransformDecodeLatin9.Name:
			r = transform.NewReader(reader, ds.Sp.transformers.DecodeISO8859_15)
		case TransformDecodeWindows1250.Name:
			r = transform.NewReader(reader, ds.Sp.transformers.DecodeWindows1250)
		case TransformDecodeWindows1252.Name:
			r = transform.NewReader(reader, ds.Sp.transformers.DecodeWindows1252)
		case TransformDecodeUtf16.Name:
			r = transform.NewReader(reader, ds.Sp.transformers.DecodeUTF16)
		case TransformDecodeUtf8.Name:
			r = transform.NewReader(reader, ds.Sp.transformers.DecodeUTF8)
		case TransformDecodeUtf8Bom.Name:
			r = transform.NewReader(reader, ds.Sp.transformers.DecodeUTF8BOM)

		case TransformEncodeLatin1.Name:
			r = transform.NewReader(reader, ds.Sp.transformers.EncodeISO8859_1)
		case TransformEncodeLatin5.Name:
			r = transform.NewReader(reader, ds.Sp.transformers.EncodeISO8859_5)
		case TransformEncodeLatin9.Name:
			r = transform.NewReader(reader, ds.Sp.transformers.EncodeISO8859_15)
		case TransformEncodeWindows1250.Name:
			r = transform.NewReader(reader, ds.Sp.transformers.EncodeWindows1250)
		case TransformEncodeWindows1252.Name:
			r = transform.NewReader(reader, ds.Sp.transformers.EncodeWindows1252)
		case TransformEncodeUtf16.Name:
			r = transform.NewReader(reader, ds.Sp.transformers.EncodeUTF16)
		case TransformEncodeUtf8.Name:
			r = transform.NewReader(reader, ds.Sp.transformers.EncodeUTF8)
		case TransformEncodeUtf8Bom.Name:
			r = transform.NewReader(reader, ds.Sp.transformers.EncodeUTF8BOM)

		default:
			return nil
		}
		return r
	}

	// decode File if requested
	if encoding, ok := ds.Sp.Config.Map["decode"]; ok {
		if nr := matchReader(encoding); nr != nil {
			return nr, true
		}
	} else if encoding, ok := ds.Sp.Config.Map["encode"]; ok {
		if nr := matchReader(encoding); nr != nil {
			return nr, true
		}
	} else {
		// auto-decode
		bReader, ok := reader.(*bufio.Reader)
		if !ok {
			bReader = bufio.NewReader(reader)
		}
		testBytes, err := bReader.Peek(3)
		if err == nil {
			// https://en.wikipedia.org/wiki/Byte_order_mark
			switch {
			case testBytes[0] == 255 && testBytes[1] == 254:
				// is UTF-16 (LE)
				g.Debug("auto-decoding UTF-16 (LE)")
				newReader = transform.NewReader(reader, ds.Sp.transformers.DecodeUTF16)
				return newReader, true
			case testBytes[0] == 254 && testBytes[1] == 255:
				// is UTF-16 (BE)
				g.Debug("auto-decoding UTF-16 (BE)")
				newReader = transform.NewReader(reader, ds.Sp.transformers.DecodeUTF16)
				return newReader, true
			case testBytes[0] == 239 && testBytes[1] == 187 && testBytes[2] == 191:
				// is UTF-8 with BOM
				g.Debug("auto-decoding UTF-8-BOM")
				newReader = transform.NewReader(reader, ds.Sp.transformers.DecodeUTF8BOM)
				return newReader, true
			}
			return bReader, true // since the reader advanced
		}
	}

	return reader, false
}

// SetFields sets the fields/columns of the Datastream
func (ds *Datastream) SetFields(fields []string) {
	if ds.Columns == nil || len(ds.Columns) != len(fields) {
		ds.Columns = make(Columns, len(fields))
	}

	for i, field := range fields {
		ds.Columns[i].Name = field
		ds.Columns[i].Position = i + 1
	}
}

// SetFileURI sets the FileURI of the columns of the Datastream
func (ds *Datastream) SetFileURI() {
	for i := range ds.Columns {
		ds.Columns[i].FileURI = cast.ToString(ds.Metadata.StreamURL.Value)
	}
}

// Collect reads a stream and return a dataset
// limit of 0 is unlimited
func (ds *Datastream) Collect(limit int) (Dataset, error) {
	// do not read ds.Columns until the rows loop ends: the producer writes it
	data := NewDataset(nil)

	// wait for first ds to start streaming.
	// columns/buffer need to be populated
	err := ds.WaitReady()
	if err != nil {
		return data, g.Error(err)
	}

	data.Result = nil
	data.Rows = [][]any{}
	limited := false

	for row := range ds.Rows() {
		data.Rows = append(data.Rows, row)
		if limit > 0 && len(data.Rows) == limit {
			limited = true
			break
		}
	}

	// a copy: NewColumns writes into its input
	data.Columns = NewColumns(slices.Clone(ds.Columns)...)

	if !limited {
		ds.SetEmpty()
	}

	ds.Context.Lock() // Close also clears the buffer
	ds.Buffer = nil
	ds.Context.Unlock()

	if ds.Err() != nil {
		return data, g.Error(ds.Err())
	}
	return data, nil
}

// Err return the error if any
func (ds *Datastream) Err() (err error) {
	if ds.rs != nil {
		if err = ds.rs.Err(); err != nil {
			return err
		}
	}
	return ds.Context.Err()
}

// Start generates the stream
// Should cycle the Iter Func until done
// metaColumnValues returns the metadata columns the stream appends, with one
// value function per column. The row path calls it for every row, the Arrow
// lane for every row of a record, so both report the same columns and values.
func (ds *Datastream) metaColumnValues() []MetaColumn {
	cols := []MetaColumn{}

	// ensure there are no duplicates
	ensureName := func(name string) string {
		name = ds.config.ColumnCasing.Apply(name, ds.config.TargetType)
		colNames := lo.Keys(ds.Columns.FieldMap(true))
		for lo.Contains(colNames, strings.ToLower(name)) {
			name = name + "_"
		}
		return name
	}

	add := func(col Column, value func(rowNum int64) any) {
		col.Position = len(ds.Columns) + len(cols) + 1
		cols = append(cols, MetaColumn{Column: col, Value: value})
	}

	if ds.Metadata.SyncedAt.Key != "" && ds.Metadata.SyncedAt.Value != nil {
		ds.Metadata.SyncedAt.Key = ensureName(ds.Metadata.SyncedAt.Key)

		// handle timestamp value
		isTimestamp := false
		if tVal, err := cast.ToTimeE(ds.Metadata.SyncedAt.Value); err == nil {
			isTimestamp = true
			ds.Metadata.SyncedAt.Value = tVal
		} else {
			ds.Metadata.SyncedAt.Value = cast.ToInt64(ds.Metadata.SyncedAt.Value)
		}

		add(Column{
			Name:        ds.Metadata.SyncedAt.Key,
			Type:        lo.Ternary(isTimestamp, TimestampzType, IntegerType),
			Description: "Sling.Metadata.SyncedAt",
			Metadata:    map[string]string{"sling_metadata": "synced_at"},
			Sourced:     true,
		}, func(rowNum int64) any {
			return ds.Metadata.SyncedAt.Value
		})
	}

	if ds.Metadata.SyncedOp.Key != "" && ds.Metadata.SyncedOp.Value != nil {
		ds.Metadata.SyncedOp.Key = ensureName(ds.Metadata.SyncedOp.Key)

		add(Column{
			Name:        ds.Metadata.SyncedOp.Key,
			Type:        StringType,
			DbPrecision: 4,
			Description: "Sling.Metadata.SyncedOp",
			Metadata:    map[string]string{"sling_metadata": "synced_op"},
			Sourced:     true,
		}, func(rowNum int64) any {
			return ds.Metadata.SyncedOp.Value
		})
	}

	if ds.Metadata.SyncedSeq.Key != "" && ds.Metadata.SyncedSeq.Value != nil {
		ds.Metadata.SyncedSeq.Key = ensureName(ds.Metadata.SyncedSeq.Key)

		add(Column{
			Name:        ds.Metadata.SyncedSeq.Key,
			Type:        BigIntType,
			Description: "Sling.Metadata.SyncedSeq",
			Metadata:    map[string]string{"sling_metadata": "synced_seq"},
			Sourced:     true,
		}, func(rowNum int64) any {
			ds.Metadata.SyncedSeq.Value = cast.ToInt64(ds.Metadata.SyncedSeq.Value) + 1
			return ds.Metadata.SyncedSeq.Value
		})
	}

	if ds.Metadata.StreamURL.Key != "" && ds.Metadata.StreamURL.Value != nil {
		ds.Metadata.StreamURL.Key = ensureName(ds.Metadata.StreamURL.Key)

		add(Column{
			Name:        ds.Metadata.StreamURL.Key,
			Type:        StringType,
			Description: "Sling.Metadata.StreamURL",
			Metadata:    map[string]string{"sling_metadata": "stream_url"},
			Sourced:     true,
		}, func(rowNum int64) any {
			return ds.Metadata.StreamURL.Value
		})
	}

	if ds.Metadata.RowNum.Key != "" {
		ds.Metadata.RowNum.Key = ensureName(ds.Metadata.RowNum.Key)

		add(Column{
			Name:        ds.Metadata.RowNum.Key,
			Type:        BigIntType,
			Description: "Sling.Metadata.RowNum",
			Metadata:    map[string]string{"sling_metadata": "row_num"},
			Sourced:     true,
		}, func(rowNum int64) any {
			return rowNum
		})
	}

	if ds.Metadata.RowID.Key != "" {
		ds.Metadata.RowID.Key = ensureName(ds.Metadata.RowID.Key)

		add(Column{
			Name:        ds.Metadata.RowID.Key,
			Type:        StringType,
			Description: "Sling.Metadata.RowID",
			Metadata:    map[string]string{"sling_metadata": "row_id"},
			Sourced:     true,
		}, func(rowNum int64) any {
			for {
				uid, err := ksuid.NewRandom()
				if err == nil {
					return uid.String()
				}
			}
		})
	}

	if ds.Metadata.ExecID.Key != "" {
		ds.Metadata.ExecID.Key = ensureName(ds.Metadata.ExecID.Key)

		add(Column{
			Name:        ds.Metadata.ExecID.Key,
			Type:        StringType,
			Description: "Sling.Metadata.ExecID",
			Metadata:    map[string]string{"sling_metadata": "exec_id"},
			Sourced:     true,
		}, func(rowNum int64) any {
			return ds.Metadata.ExecID.Value
		})
	}

	return cols
}

func (ds *Datastream) Start() (err error) {
	// recover from panic
	defer func() {
		if r := recover(); r != nil {
			err := g.Error("panic occurred! %#v\n%s", r, string(debug.Stack()))
			ds.Context.CaptureErr(err)
		}
	}()

	if !ds.NoDebug {
		g.Trace("new ds.Start %s", ds.ID)
	}

	if ds.ArrowOnly {
		return ds.startArrow()
	}

	if ds.it == nil {
		err = g.Error("iterator not defined")
		return g.Error(err, "need to define iterator")
	}

	castAllColumns := len(ds.Sp.Config.Columns) == 1 && ds.Sp.Config.Columns[0].Name == "*"
	if SampleSize == 0 || castAllColumns {
		goto skipBuffer
	}

loop:
	for ds.it.next() {
		select {
		case <-ds.Context.Ctx.Done():
			if ds.Context.Err() != nil {
				err = g.Error(ds.Context.Err())
				return
			}
			break loop
		case <-ds.it.Context.Ctx.Done():
			if ds.it.Context.Err() != nil {
				err = g.Error(ds.it.Context.Err())
				ds.Context.CaptureErr(err, "Failed to scan")
				return
			}
			break loop
		default:
			if ds.it.Counter == 1 && !ds.NoDebug {
				g.Trace("first row of %s => %#v", ds.ID, ds.it.Row) // trace first row for debugging
			}

			row := ds.Sp.ProcessRow(ds.it.Row)

			// evaluate transforms, only to determine if type change
			// will be re-evaluated again below for storing result
			if transforms := ds.Sp.Config.Transforms; transforms != nil {
				// make a copy of row so we don't reference the pointed values
				rowCopy := make([]any, len(row))
				copy(rowCopy, row)
				newRow, err := ds.Sp.Config.Transforms.Evaluate(rowCopy)
				if ds.Context.CaptureErr(err) {
					break loop
				}

				// determine if column type changed
				for i, oldVal := range row {
					col := ds.Columns[i]
					newVal := newRow[i]
					if newVal == nil {
						continue // a null has no type
					}
					colType := col.Type
					oldType := ds.Sp.CheckType(oldVal)
					newType := ds.Sp.CheckType(newVal)
					if oldType != newType && colType != newType {
						switch {
						case colType.IsDatetime() && newType.IsDatetime(): // leave as is on orig column
						case colType.IsDecimal() && newType.IsNumber(): // leave decimal on orig column
						case colType.IsString() && newType.IsString(): // leave string as is
						default:
							// set directly since we're still profiling
							g.Debug("column type change from transforms for %s (from %s to %s)", col.Name, col.Type, newType)
							ds.Columns[i].Type = newType
							if df := ds.Df(); df != nil {
								if col := df.Columns.GetColumn(ds.Columns[i].Name); col != nil {
									col.Type = newType
								}
							}
						}
					}
				}
			}

			ds.Buffer = append(ds.Buffer, row)
			if ds.it.Counter >= cast.ToUint64(SampleSize) {
				break loop
			}
		}
	}

skipBuffer:

	// infer types
	if !ds.Inferred && len(ds.Buffer) > 0 {
		sampleData := NewDataset(ds.Columns)
		sampleData.Rows = ds.Buffer
		sampleData.NoDebug = ds.NoDebug
		sampleData.SafeInference = ds.SafeInference
		sampleData.Sp.dateLayouts = ds.Sp.dateLayouts
		sampleData.Sp.Config = ds.Sp.Config
		sampleData.InferColumnTypes()
		ds.Columns = sampleData.Columns
		ds.Inferred = true
	} else if len(ds.Sp.Config.Columns) > 0 || !ds.config.ColumnCasing.IsEmpty() {
		ds.Columns = ds.Columns.Coerce(ds.Sp.Config.Columns, true, ds.config.ColumnCasing, ds.config.TargetType)
		ds.Inferred = true
	}

	// set to have it loop process
	ds.it.dsBufferI = 0

	if ds.it.Context.Err() != nil {
		err = g.Error(ds.it.Context.Err(), "error in getting rows")
		return
	}

	// add metadata
	metaValuesMap := map[int]func(it *Iterator) any{}
	{
		// the metadata columns come from the same definitions the Arrow lane
		// uses, so a run reports them on either path
		for _, mc := range ds.metaColumnValues() {
			mc := mc
			ds.Columns = append(ds.Columns, mc.Column)
			metaValuesMap[mc.Column.Position-1] = func(it *Iterator) any {
				return mc.Value(int64(it.StreamRowNum))
			}
		}
	}

	// setMetaValues sets mata column values
	setMetaValues := func(it *Iterator) []any { return it.Row }
	if len(metaValuesMap) > 0 {
		setMetaValues = func(it *Iterator) []any {
			for len(it.Row) < len(ds.Columns) {
				it.Row = append(it.Row, nil)
			}
			for i, f := range metaValuesMap {
				it.Row[i] = f(it)
			}
			return it.Row
		}
	}

	// a column without a valid type is a string (as in NewColumns). Set it
	// before other goroutines read ds.Columns.
	for i := range ds.Columns {
		if !ds.Columns[i].Type.IsValid() {
			ds.Columns[i].Type = StringType
		}
	}

	ds.publishBwTypes()

	if !ds.NoDebug && ds.Metadata.StreamURL.Value != nil {
		g.Trace("%s.StreamURL => %s", ds.ID, ds.Metadata.StreamURL.Value)
	}

	ds.SetReady()

	go func() {
		// recover from panic
		defer func() {
			if r := recover(); r != nil {
				err := g.Error("panic occurred! %#v\n%s", r, string(debug.Stack()))
				ds.Context.CaptureErr(err)
			}
		}()

		var err error
		defer ds.Close()
		defer ds.publishStats() // final copy, before Close

		if ds.CurrentBatch == nil {
			ds.CurrentBatch = ds.NewBatch(ds.Columns)
		}

		row := make([]any, len(ds.Columns))
		rowPtrs := make([]any, len(ds.Columns))
		for i := range row {
			// cast the interface place holders
			row[i] = ds.Sp.CastType(row[i], ds.Columns[i].Type)
			rowPtrs[i] = &row[i]
		}

		defer func() {
			// if any error occurs during iteration
			if ds.it.Context.Err() != nil {
				ds.Context.CaptureErr(ds.it.Context.Err())
			}
		}()

	loop:
		for ds.it.next() {

			if ds.SchemaOnly {
				break // don't push any rows
			}

			// a pause or a schema change runs schemaChgLoop again for the same
			// row, which CastRow already changed: transform it only once
			transformed := false

		schemaChgLoop:
			for {
				// reprocess row if needed (to expand it as needed)
				ds.it.Row = setMetaValues(ds.it)
				if ds.it.IsCasted || ds.it.RowIsCasted {
					row = ds.it.Row
				} else {
					// evaluate transforms
					if transforms := ds.Sp.Config.Transforms; transforms != nil && !transformed {
						// normalize raw values ([]byte -> string) as the sample rows are
						ds.it.Row, err = transforms.Evaluate(ds.Sp.ProcessRow(ds.it.Row))
						if ds.Context.CaptureErr(err) {
							break loop
						}
						transformed = true
					}
					row = ds.Sp.CastRow(ds.it.Row, ds.Columns)
				}
				if ds.config.SkipBlankLines && ds.Sp.rowBlankValCnt == len(row) {
					goto loop
				}

				if ds.Sp.skipCurrent {
					ds.Sp.skipCurrent = false // reset
					goto loop
				}

				if ds.Limited() {
					break loop
				}

				if df := ds.Df(); df != nil {
					select {
					case <-ds.pauseChan:
						<-ds.unpauseChan // wait for unpause
						goto schemaChgLoop

					// only consume channel if df exists
					case schemaChgVal := <-ds.schemaChgChan:
						ds.CurrentBatch.Close()

						if schemaChgVal.Added && df.OnColumnAdded != nil {
							// g.DebugLow("adding columns %s", g.Marshal(schemaChgVal.AddedCols.Types()))
							if _, ok := df.AddColumns(schemaChgVal.AddedCols, false, ds.ID); !ok {
								ds.schemaChgChan <- schemaChgVal // requeue to try adding again
							}
						} else if df.OnColumnChanged != nil {
							// g.DebugLow("changing column %s to %s", df.Columns[schemaChgVal.I].Name, schemaChgVal.Type)
							if !df.ChangeColumn(schemaChgVal.ChangedIndex, schemaChgVal.ChangedType, ds.ID) {
								ds.schemaChgChan <- schemaChgVal // requeue to try changing again
							}
						}
						goto schemaChgLoop
					default:
					}
				}

				select {
				case <-ds.pauseChan:
					<-ds.unpauseChan // wait for unpause
					goto schemaChgLoop

				default:
					if ds.CurrentBatch.closed {
						ds.CurrentBatch = ds.NewBatch(ds.Columns)
					}
					break schemaChgLoop
				}
			}

			select {
			case <-ds.Context.Ctx.Done():
				if df := ds.Df(); df != nil {
					df.Context.CaptureErr(ds.Err())
				}
				break loop
			case <-ds.it.Context.Ctx.Done():
				if ds.it.Context.Err() != nil {
					err = g.Error(ds.it.Context.Err())
					ds.Context.CaptureErr(err, "Failed to scan")
					if df := ds.Df(); df != nil {
						df.Context.CaptureErr(ds.Err())
					}
				}
				break loop
			default:
				ds.CurrentBatch.Push(row)
			}
		}

		// close batch
		ds.CurrentBatch.Close()

		ds.SetEmpty()

		if !ds.NoDebug {
			g.Trace("Pushed %d rows for %s", ds.it.Counter, ds.ID)
		}
	}()

	return
}

func (ds *Datastream) Rows() iter.Seq[[]any] {
	return func(yield func([]any) bool) {
		if ds.ArrowOnly {
			// A sink took the row branch on an Arrow stream. Do not panic: the
			// error names the wiring bug and ends the run with a useful message.
			ds.Context.CaptureErr(g.Error("arrow lane: row consumer on an Arrow stream"))
			return
		}

		for batch := range ds.BatchChan {
			for row := range batch.Rows() {
				if !yield(row) {
					return
				}
			}
		}
	}
}

func (ds *Datastream) SetMetadata(jsonStr string) {
	if jsonStr != "" {
		streamValue := ds.Metadata.StreamURL.Value
		g.Unmarshal(jsonStr, &ds.Metadata)
		if ds.Metadata.StreamURL.Value == nil {
			ds.Metadata.StreamURL.Value = streamValue
		}
	}
}

// ConsumeJsonReader uses the provided reader to stream JSON
// This will put each JSON rec as one string value
// so payload can be processed downstream
func (ds *Datastream) ConsumeJsonReader(reader io.Reader) (err error) {
	reader2, err := AutoDecompress(reader)
	if err != nil {
		return g.Error(err, "Could not decompress reader")
	}

	// decode File if requested by transform
	if newReader, ok := ds.transformReader(reader2); ok {
		reader2 = newReader
	}

	js := ds.newJSONStream(reader2)
	ds.it = ds.NewIterator(ds.Columns, js.NextFunc)

	err = ds.Start()
	if err != nil {
		return g.Error(err, "could start datastream")
	}
	return
}

// ConsumeXmlReader uses the provided reader to stream XML
// This will put each XML rec as one string value
// so payload can be processed downstream
func (ds *Datastream) ConsumeXmlReader(reader io.Reader) (err error) {
	reader2, err := AutoDecompress(reader)
	if err != nil {
		return g.Error(err, "Could not decompress reader")
	}

	// decode File if requested by transform
	if newReader, ok := ds.transformReader(reader2); ok {
		reader2 = newReader
	}

	decoder := NewXMLDecoder(reader2)
	decoder.floatInts = ds.Sp.Config.Jmespath != "" || ds.Sp.Config.Jq != ""
	js := NewJSONStream(ds, decoder, ds.Sp.Config.Flatten, ds.Sp.Config.Jmespath, ds.Sp.Config.Jq)
	ds.it = ds.NewIterator(ds.Columns, js.NextFunc)

	err = ds.Start()
	if err != nil {
		return g.Error(err, "could start datastream")
	}
	return
}

type ReaderReady struct {
	Reader io.Reader
	URI    string

	// Open obtains the body. It can run again to replace a body that a
	// remote store reset while the body sat idle (e.g. in a prefetch queue).
	Open func() (io.Reader, error)

	mu        sync.Mutex
	opened    bool
	closed    bool
	delivered int64 // raw bytes handed to the consumer, for resume on reopen
	reopens   int
}

const readerReadyMaxReopens = 2

// GetReader returns the reader. It opens on first use. A failed Open is
// retried on the next call. When Open is set, the returned reader recovers
// from a reset body: it reopens, skips the bytes already delivered, and
// resumes (see Read).
func (rr *ReaderReady) GetReader() (io.Reader, error) {
	if rr == nil {
		return nil, g.Error("nil reader")
	}
	if rr.Open == nil {
		return rr.Reader, nil
	}

	rr.mu.Lock()
	defer rr.mu.Unlock()

	if rr.closed {
		return nil, g.Error("reader is closed")
	}

	if !rr.opened {
		reader, err := rr.Open()
		if err != nil {
			// do not cache; the consumer retries at the point of use
			return nil, err
		}
		rr.Reader = reader
		rr.opened = true
	}

	return rr, nil
}

// Prefetch opens the body ahead of consumption. An error is not returned:
// GetReader retries the open at the point of use.
func (rr *ReaderReady) Prefetch() {
	if rr == nil || rr.Open == nil {
		return
	}

	rr.mu.Lock()
	defer rr.mu.Unlock()

	if rr.closed || rr.opened {
		return
	}

	if reader, err := rr.Open(); err == nil {
		rr.Reader = reader
		rr.opened = true
	}
}

// Read delegates to the body. On a read error before any byte of this call,
// it reopens the body, skips the bytes already delivered, and retries. This
// recovers a body that a remote store reset while it sat idle.
func (rr *ReaderReady) Read(p []byte) (n int, err error) {
	rr.mu.Lock()
	defer rr.mu.Unlock()

	if rr.closed {
		return 0, g.Error("reader is closed")
	}

	if !rr.opened {
		reader, oerr := rr.Open()
		if oerr != nil {
			return 0, oerr
		}
		rr.Reader = reader
		rr.opened = true
	}

	for {
		n, err = rr.Reader.Read(p)
		if n > 0 {
			rr.delivered += int64(n)
		}
		if err == nil || err == io.EOF {
			return n, err
		}
		if n > 0 {
			// deliver the bytes; the error resurfaces on the next call
			return n, nil
		}
		if rerr := rr.reopenLocked(err); rerr != nil {
			return 0, rerr
		}
	}
}

// reopenLocked replaces a dead body and skips to the resume offset.
// The caller must hold rr.mu.
func (rr *ReaderReady) reopenLocked(cause error) error {
	if rr.Open == nil || rr.reopens >= readerReadyMaxReopens {
		return cause
	}
	rr.reopens++

	if c, ok := rr.Reader.(io.Closer); ok && rr.Reader != nil {
		c.Close()
	}

	g.Debug("reopening reader (attempt %d) from %s after read error: %s", rr.reopens+1, rr.URI, cause.Error())

	reader, err := rr.Open()
	if err != nil {
		return g.Error(err, "could not reopen reader for %s (after read error: %s)", rr.URI, cause.Error())
	}

	if rr.delivered > 0 {
		if _, err = io.CopyN(io.Discard, reader, rr.delivered); err != nil {
			if c, ok := reader.(io.Closer); ok {
				c.Close()
			}
			return g.Error(err, "could not skip to offset %d on reopened reader for %s", rr.delivered, rr.URI)
		}
	}

	rr.Reader = reader
	return nil
}

// Close closes an unused or finished body. Safe to call more than once.
func (rr *ReaderReady) Close() error {
	if rr == nil {
		return nil
	}

	rr.mu.Lock()
	defer rr.mu.Unlock()

	if rr.closed {
		return nil
	}
	rr.closed = true

	if c, ok := rr.Reader.(io.Closer); ok && rr.Reader != nil {
		return c.Close()
	}
	return nil
}

func drainReaderReadyCh(ch <-chan *ReaderReady) {
	if ch == nil {
		return
	}
	for rr := range ch {
		rr.Close()
	}
}

func (ds *Datastream) ConsumeJsonReaderChl(readerChn chan *ReaderReady, isXML bool) (err error) {

	var current *ReaderReady

	nextJSON := func(reader *ReaderReady) (*jsonStream, error) {
		if current != nil {
			current.Close()
		}
		current = reader

		// set URI
		ds.Metadata.StreamURL.Value = reader.URI

		// open now that we are ready to consume
		reader1, err := reader.GetReader()
		if err != nil {
			return nil, g.Error(err, "could not get reader")
		}

		// decompress if needed
		reader2, err := AutoDecompress(reader1)
		if err != nil {
			return nil, g.Error(err, "could not auto-decompress")
		}

		// decode File if requested by transform
		if newReader, ok := ds.transformReader(reader2); ok {
			reader2 = newReader
		}

		if isXML {
			return NewJSONStream(ds, xml.NewDecoder(reader2), ds.Sp.Config.Flatten, ds.Sp.Config.Jmespath, ds.Sp.Config.Jq), nil
		}
		return ds.newJSONStream(reader2), nil
	}

	first, ok := <-readerChn
	if !ok || first == nil {
		ds.SetReady()
		ds.Close()
		return nil
	}

	js, err := nextJSON(first)
	if err != nil {
		if current != nil {
			current.Close()
		}
		go drainReaderReadyCh(readerChn)
		return
	}

	stopJSON := func() {
		if current != nil {
			current.Close()
			current = nil
		}
		js = nil
	}

	nextFunc := func(it *Iterator) bool {
		if js == nil {
			return false
		}

	processNext:
		hasNext := js.NextFunc(it)

		if !hasNext && it.Context.Err() == nil {
			// next reader
			for reader := range readerChn {
				if reader == nil {
					stopJSON()
					return false
				}

				jsNew, err := nextJSON(reader)
				if err != nil {
					it.ds.Context.CaptureErr(g.Error(err, "Error getting next reader"))
					stopJSON()
					go drainReaderReadyCh(readerChn)
					return false
				}

				// keep column map & sp
				jsNew.ColumnMap = js.ColumnMap
				jsNew.sp = js.sp
				js = jsNew

				goto processNext
			}
			stopJSON()
		} else if !hasNext {
			stopJSON()
		}

		// set stream url
		if it.dsBufferI == -1 {
			// still buffering
			streamURL := cast.ToString(ds.Metadata.StreamURL.Value)
			it.dsBufferStream = append(it.dsBufferStream, streamURL)
		}

		return hasNext
	}

	ds.it = ds.NewIterator(ds.Columns, nextFunc)
	ds.SetFileURI()

	err = ds.Start()
	if err != nil {
		return g.Error(err, "could start datastream")
	}
	return
}

// ConsumeCsvReaderChl reads a channel of readers. Should be safe to use with
// header top row
func (ds *Datastream) ConsumeCsvReaderChl(readerChn chan *ReaderReady) (err error) {

	c := CSV{
		NoHeader:        !ds.config.Header,
		SkipLines:       ds.config.SkipLines,
		FieldsPerRecord: ds.config.FieldsPerRec,
		Escape:          ds.config.Escape,
		Quote:           ds.config.Quote,
		Delimiter:       ",",
		NoDebug:         ds.NoDebug,
	}

	if ds.config.Delimiter != "" {
		c.Delimiter = ds.config.Delimiter
	}

	var current *ReaderReady

	nextCSV := func(reader *ReaderReady) (r csv.CsvReaderLike, err error) {
		if current != nil {
			current.Close()
		}
		current = reader

		// set URI
		ds.Metadata.StreamURL.Value = reader.URI

		// open now that we are ready to consume
		if c.Reader, err = reader.GetReader(); err != nil {
			return r, g.Error(err, "could not get reader")
		}

		// decompress if needed
		readerDecompr, err := AutoDecompress(c.Reader)
		if err != nil {
			return r, g.Error(err, "could not auto-decompress")
		}

		// decode File if requested by transform
		c.Reader = readerDecompr
		if newReader, ok := ds.transformReader(c.Reader); ok {
			c.Reader = newReader
		}

		r, err = c.getReader()
		if err != nil {
			err = g.Error(err, "could not get reader")
			ds.Context.CaptureErr(err)
		}
		return
	}

	var r csv.CsvReaderLike
	var row0 []string
	for reader := range readerChn {
		r, err = nextCSV(reader)
		if err != nil {
			if current != nil {
				current.Close()
			}
			go drainReaderReadyCh(readerChn)
			return
		} else if r == nil {
			if current != nil {
				current.Close()
			}
			go drainReaderReadyCh(readerChn)
			return g.Error("no reader was returned for: %s", ds.Metadata.StreamURL.Value)
		}

		row0, err = r.Read()
		if err == io.EOF {
			if ds.Metadata.StreamURL.Value != nil {
				g.Debug("csv stream provided is empty (%s)", ds.Metadata.StreamURL.Value)
			}

			// if first reader is empty, continue cycling until non-empty file
			continue
		} else if err != nil {
			err = g.Error(err, "could not parse header line")
			ds.Context.CaptureErr(err)
			if current != nil {
				current.Close()
			}
			go drainReaderReadyCh(readerChn)
			return err
		}

		break // got header row
	}

	if err == io.EOF {
		// all readers are empty
		ds.SetReady()
		ds.Close()
		return nil
	} else if c.FieldsPerRecord == 0 || len(ds.Columns) != len(row0) {
		ds.SetFields(CleanHeaderRow(row0))
	}

	var colMap map[int]int
	nextFunc := func(it *Iterator) bool {

	processNext:
		if r == nil {
			return false
		}
		row, err := r.Read()
		if err == io.EOF {
			c.File.Close()

			for reader := range readerChn {
				if reader == nil {
					if current != nil {
						current.Close()
						current = nil
					}
					r = nil
					return false
				}

				r, err = nextCSV(reader)
				if err != nil {
					it.ds.Context.CaptureErr(g.Error(err, "Error getting next reader"))
					if current != nil {
						current.Close()
						current = nil
					}
					r = nil
					go drainReaderReadyCh(readerChn)
					return false
				} else if r == nil {
					continue
				}

				// analyze header for subsequent CSVs, since c.getReader() injects header line if missing
				row0, _ = r.Read()
				row0 = CleanHeaderRow(row0)

				// some files may have new columns
				fm := it.ds.Columns.FieldMap(true)
				toAdd := Columns{}
				for _, name := range row0 {
					if _, ok := fm[strings.ToLower(name)]; !ok {
						// field is not found, so we need to add
						toAdd = append(toAdd, Column{Name: name, Type: StringType, Position: len(it.ds.Columns) + 1})
					}
				}

				// add new columns, ensure all columns exist
				if len(toAdd) > 0 {
					it.ds.AddColumns(toAdd, false)
				}

				// set column mapping if in different order
				if g.Marshal(row0) != g.Marshal(it.ds.Columns.Names()) {
					fm := it.ds.Columns.FieldMap(true)
					colMap = map[int]int{}
					for incorrectI, name := range row0 {
						colMap[incorrectI] = fm[strings.ToLower(name)]
					}
				} else {
					colMap = nil
				}

				goto processNext
			}

			if current != nil {
				current.Close()
				current = nil
			}
			r = nil
			return false
		} else if err != nil {
			it.ds.Context.CaptureErr(g.Error(err, "Error reading file"))
			if current != nil {
				current.Close()
				current = nil
			}
			r = nil
			go drainReaderReadyCh(readerChn)
			return false
		}

		if len(row) > len(it.ds.Columns) {
			it.addNewColumns(len(row))
		}

		if colMap != nil {
			// a stale colMap can target an index past the current schema, widen it
			maxCorrectI := -1
			for _, correctI := range colMap {
				if correctI > maxCorrectI {
					maxCorrectI = correctI
				}
			}
			if maxCorrectI >= len(it.ds.Columns) {
				it.addNewColumns(maxCorrectI + 1)
			}

			// remake row in proper order. row has new structure
			correctRow := make([]string, len(it.ds.Columns))
			for incorrectI, correctI := range colMap {
				// Ensure the target index correctI is valid for correctRow (current schema length)
				if correctI < len(correctRow) {
					// Ensure the source index incorrectI is valid for the current data row's length
					if incorrectI < len(row) {
						correctRow[correctI] = row[incorrectI]
					}
				} else {
					// This would indicate a schema synchronization issue where colMap's target index
					// is out of bounds for the current datastream schema size (len(it.ds.Columns)).
					// This case should ideally not be hit if schema updates are perfectly synchronized.
					// correctI is out of range here, so do not index the schema with it.
					err = g.Error("CSV Schema inconsistency at row #%d (%s): colMap index %d is out of bounds for current schema length %d. Here are all the columns detected: %s", it.Counter+1, ds.Metadata.StreamURL.Value, correctI, len(correctRow), g.Marshal(it.ds.Columns.Names()))
					it.ds.Context.CaptureErr(err)
					return false
				}
			}
			row = correctRow
		}

		it.Row = make([]any, len(row))
		var val any
		for i, val0 := range row {
			if i < len(it.ds.Columns) {
				if col := it.ds.Columns[i]; col.Type != "" && !col.IsString() {
					val0 = strings.TrimSpace(val0)
					if val0 == "" {
						val = nil
					} else {
						val = val0
					}
				} else {
					val = val0
				}
			} else {
				it.addNewColumns(len(row))
				val = val0
			}
			it.Row[i] = val
		}

		// set stream url
		if it.dsBufferI == -1 {
			// still buffering
			streamURL := cast.ToString(ds.Metadata.StreamURL.Value)
			it.dsBufferStream = append(it.dsBufferStream, streamURL)
		}

		return true
	}

	ds.it = ds.NewIterator(ds.Columns, nextFunc)
	ds.SetFileURI()

	err = ds.Start()
	if err != nil {
		return g.Error(err, "could start datastream")
	}

	return
}

// ConsumeCsvReader uses the provided reader to stream rows
func (ds *Datastream) ConsumeCsvReader(reader io.Reader) (err error) {
	c := CSV{
		Reader:          reader,
		NoHeader:        !ds.config.Header,
		SkipLines:       ds.config.SkipLines,
		FieldsPerRecord: ds.config.FieldsPerRec,
		Escape:          ds.config.Escape,
		Quote:           ds.config.Quote,
		Delimiter:       ",",
		NoDebug:         ds.NoDebug,
	}

	if ds.config.Delimiter != "" {
		c.Delimiter = ds.config.Delimiter
	}

	// decompress if needed
	readerDecompr, err := AutoDecompress(reader)
	if err != nil {
		err = g.Error(err, "could not AutoDecompress")
		ds.Context.CaptureErr(err)
		return err
	}

	// decode File if requested by transform
	c.Reader = readerDecompr
	if newReader, ok := ds.transformReader(readerDecompr); ok {
		c.Reader = newReader
	}

	r, err := c.getReader()
	if err != nil {
		err = g.Error(err, "could not get reader")
		ds.Context.CaptureErr(err)
		return err
	}

	// set delimiter
	// ds.config.Delimiter = string(c.Delimiter)

	row0, err := r.Read()
	if err == io.EOF {
		if ds.Metadata.StreamURL.Value != nil {
			g.Debug("csv stream provided is empty (%s)", ds.Metadata.StreamURL.Value)
		} else {
			g.Trace("csv stream is empty for %s", ds.ID)
		}
		err = nil
	} else if err != nil {
		err = g.Error(err, "could not parse header line")
		ds.Context.CaptureErr(err)
		return err
	}

	if len(row0) > 0 && (c.FieldsPerRecord == 0 || len(ds.Columns) != len(row0) || len(ds.Columns) == 0) {
		ds.SetFields(CleanHeaderRow(row0))
	}

	nextFunc := func(it *Iterator) bool {

		row, err := r.Read()
		if err == io.EOF {
			c.File.Close()
			return false
		} else if err != nil {
			it.ds.Context.CaptureErr(g.Error(err, "Error reading file"))
			return false
		}

		it.Row = make([]any, len(row))
		var val any
		for i, val0 := range row {
			if i < len(it.ds.Columns) {
				if !it.ds.Columns[i].IsString() {
					val0 = strings.TrimSpace(val0)
					if val0 == "" {
						val = nil
					} else {
						val = val0
					}
				} else {
					val = val0
				}
			} else {
				it.addNewColumns(len(row))
				val = val0
			}
			it.Row[i] = val
		}

		return true
	}

	ds.it = ds.NewIterator(ds.Columns, nextFunc)
	ds.SetFileURI()

	err = ds.Start()
	if err != nil {
		return g.Error(err, "could start datastream")
	}

	return
}

// ConsumeArrowReaderSeeker uses the provided reader to stream rows
func (ds *Datastream) ConsumeArrowReaderSeeker(reader *os.File) (err error) {
	// a .arrow file can have the IPC stream format (older lane output)
	if isFile, err := IsArrowIPCFile(reader); err != nil {
		return err
	} else if !isFile {
		return ds.ConsumeArrowReaderStream(reader)
	}

	selected := ds.Columns.Names()

	a, err := NewArrowFileReader(reader, selected)
	if err != nil {
		return g.Error(err, "could create arrow stream")
	}

	ds.Columns = a.Columns()
	ds.Inferred = ds.Columns.Sourced()
	ds.it = ds.NewIterator(ds.Columns, a.nextFunc)
	ds.SetFileURI()

	err = ds.Start()
	if err != nil {
		return g.Error(err, "could start datastream")
	}

	return
}

// ConsumeArrowRecords streams an Arrow IPC file as records, for the arrow
// lane. The file schema is the stream schema: the cache writer built it with
// ColumnsToArrowSchema, so it already carries the Sling-derived types. The
// file is closed when the datastream closes.
func (ds *Datastream) ConsumeArrowRecords(file *os.File, lane ArrowLane) (err error) {
	reader, err := ipc.NewFileReader(file)
	if err != nil {
		return g.Error(err, "could not read arrow file")
	}

	rs := NewRecordStream(ds.Context, lane, reader.Schema(), ArrowLaneBuffer)
	ds.setArrowStream(rs)
	ds.SetFileURI()
	ds.Defer(func() { _ = file.Close() })

	go func() {
		defer reader.Close()
		defer func() {
			if r := recover(); r != nil {
				rs.Close(g.Error("panic occurred! %#v\n%s", r, string(debug.Stack())))
			}
		}()

		for i := range reader.NumRecords() {
			rec, err := reader.RecordBatchAt(i)
			if err != nil {
				rs.Close(g.Error(err, "could not read arrow record %d", i))
				return
			}
			// Push takes the record: it releases it when the stream is closed
			if err := rs.Push(rec); err != nil {
				rs.Close(err)
				return
			}
		}
		rs.Close(nil)
	}()

	err = ds.Start()
	if err != nil {
		return g.Error(err, "could start datastream")
	}

	return
}

// ConsumeArrowFile puts the datastream in Arrow mode on a local Arrow IPC file
// that the sink loads by itself. Only the footer schema is read: no record is
// decoded and no goroutine starts. rows is the count the producer knows, -1 when
// unknown. The stream format returns an error, so the caller can fall back.
func (ds *Datastream) ConsumeArrowFile(path string, rows int64) (err error) {
	file, err := os.Open(path)
	if err != nil {
		return g.Error(err, "could not open arrow file %s", path)
	}
	defer file.Close()

	isFile, err := IsArrowIPCFile(file)
	if err != nil {
		return err
	} else if !isFile {
		return g.Error("arrow file %s is not the IPC file format", path)
	}

	schema, err := ArrowIPCFileSchema(file)
	if err != nil {
		return err
	}

	info, err := file.Stat()
	if err != nil {
		return g.Error(err, "could not stat arrow file %s", path)
	}

	ds.arrowFile = &ArrowFile{Path: path, Schema: schema, Rows: rows, Size: info.Size(), ds: ds}
	ds.Columns = ArrowSchemaToColumns(schema)
	ds.ArrowOnly = true
	ds.Inferred = true
	ds.SetFileURI()

	if err = ds.Start(); err != nil {
		return g.Error(err, "could start datastream")
	}

	return nil
}

// ArrowFile returns the file of a ConsumeArrowFile stream, nil otherwise.
func (ds *Datastream) ArrowFile() *ArrowFile {
	return ds.arrowFile
}

// MarkArrowFileLoaded tells that the sink loaded the file: it sets the row and
// byte counts and closes the datastream.
func (ds *Datastream) MarkArrowFileLoaded(rows int64) {
	atomic.StoreUint64(&ds.Count, uint64(rows))
	if ds.arrowFile != nil {
		ds.Bytes.Store(uint64(ds.arrowFile.Size))
	}
	ds.Close()
}

// ArrowIPCFileSchema returns the schema of an Arrow IPC file and rewinds the
// file, so the same handle can be read afterwards. The file format gives the
// footer schema. The stream format (older lane output) gives the schema
// message at the start.
func ArrowIPCFileSchema(file *os.File) (schema *arrow.Schema, err error) {
	isFile, err := IsArrowIPCFile(file)
	if err != nil {
		return nil, err
	}

	if isFile {
		reader, err := ipc.NewFileReader(file)
		if err != nil {
			return nil, g.Error(err, "could not read arrow file footer")
		}
		schema = reader.Schema()
		reader.Close()
	} else {
		reader, err := ipc.NewReader(file)
		if err != nil {
			return nil, g.Error(err, "could not read arrow stream schema")
		}
		schema = reader.Schema()
		reader.Release()
	}

	if _, err = file.Seek(0, io.SeekStart); err != nil {
		return nil, g.Error(err, "could not rewind arrow file")
	}

	return schema, nil
}

// IsArrowIPCFile reports whether the file has the magic bytes of the Arrow
// IPC file format (ARROW1). It is false for the IPC stream format. The file
// is rewound.
func IsArrowIPCFile(file *os.File) (bool, error) {
	magic := make([]byte, 6)
	n, err := io.ReadFull(file, magic)
	if err != nil && err != io.ErrUnexpectedEOF && err != io.EOF {
		return false, g.Error(err, "could not read arrow file magic")
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		return false, g.Error(err, "could not rewind arrow file")
	}
	return n == 6 && string(magic) == "ARROW1", nil
}

// ConsumeParquetReader uses the provided reader to stream rows
func (ds *Datastream) ConsumeParquetReaderSeeker(reader *os.File) (err error) {
	selected := ds.Columns.Names()

	// p, err := NewParquetStream(reader, Columns{}) // old version
	p, err := NewParquetArrowReader(reader, selected)
	if err != nil {
		return g.Error(err, "could create parquet stream")
	}

	ds.Columns = p.Columns()
	ds.Inferred = ds.Columns.Sourced()
	ds.it = ds.NewIterator(ds.Columns, p.nextFunc)
	ds.SetFileURI()

	err = ds.Start()
	if err != nil {
		return g.Error(err, "could start datastream")
	}

	return
}

// ConsumeParquetReader uses the provided reader to stream rows
func (ds *Datastream) ConsumeParquetReader(reader io.Reader) (err error) {
	// need to write to temp file prior
	parquetPath := path.Join(env.GetTempFolder(), g.NewTsID("parquet.temp")+".parquet")
	ds.Defer(func() { env.RemoveLocalTempFile(parquetPath) })

	file, err := os.Create(parquetPath)
	if err != nil {
		return g.Error(err, "Unable to create temp file: "+parquetPath)
	}

	g.Debug("downloading to temp file on disk: %s", parquetPath)
	bw, err := io.Copy(file, reader)
	if err != nil {
		return g.Error(err, "Unable to write to temp file: "+parquetPath)
	}
	g.Debug("wrote %d bytes to %s", bw, parquetPath)

	_, err = file.Seek(0, 0) // reset to beginning
	if err != nil {
		return g.Error(err, "Unable to seek to beginning of temp file: "+parquetPath)
	}

	return ds.ConsumeParquetReaderSeeker(file)
}

// ConsumeArrowReaderStream uses the provided reader to stream rows
func (ds *Datastream) ConsumeArrowReaderStream(reader io.Reader) (err error) {

	selected := ds.Columns.Names()

	a, err := NewArrowReader(reader, selected)
	if err != nil {
		return g.Error(err, "could create arrow stream")
	}
	ds.Defer(func() { a.Context.Cancel() }) // stops the read loop

	ds.Columns = a.Columns().KeepSourcedTypes(ds.Columns)
	ds.Inferred = ds.Columns.Sourced()
	ds.it = ds.NewIterator(ds.Columns, a.nextFunc)
	ds.SetFileURI()

	err = ds.Start()
	if err != nil {
		return g.Error(err, "could start datastream")
	}

	return
}

func (ds *Datastream) ConsumeArrowReader(reader io.Reader) (err error) {

	data, reader2, err := g.Peek(reader, 0)
	if err != nil {
		return err
	}

	if peekStr := string(data); strings.HasPrefix(peekStr, "ARROW1") {

		// need to write to temp file prior
		arrowPath := path.Join(env.GetTempFolder(), g.NewTsID("arrow.temp")+".arrows")
		ds.Defer(func() { env.RemoveLocalTempFile(arrowPath) })

		file, err := os.Create(arrowPath)
		if err != nil {
			return g.Error(err, "Unable to create temp file: "+arrowPath)
		}

		g.Debug("downloading to temp file on disk: %s", arrowPath)
		bw, err := io.Copy(file, reader2)
		if err != nil {
			return g.Error(err, "Unable to write to temp file: "+arrowPath)
		}
		g.Debug("wrote %d bytes to %s", bw, arrowPath)

		_, err = file.Seek(0, 0) // reset to beginning
		if err != nil {
			return g.Error(err, "Unable to seek to beginning of temp file: "+arrowPath)
		}

		return ds.ConsumeArrowReaderSeeker(file)
	}

	// if IPC stream
	return ds.ConsumeArrowReaderStream(reader2)
}

// ConsumeParquetReader uses the provided reader to stream rows
func (ds *Datastream) ConsumeParquetReaderDuckDb(uri string, sc FileStreamConfig) (err error) {

	props := g.MapToKVArr(sc.Props)
	r, err := NewParquetReaderDuckDb(uri, props...)
	if err != nil {
		return g.Error(err, "could not create ParquetDuckDb")
	}

	sc.DuckDBFilename = ds.Metadata.StreamURL.Key != ""
	sql := r.MakeQuery(sc)
	ds, err = r.Duck.Stream(sql, g.M("datastream", ds, "filename", sc.AddsFilenameColumn()))
	if err != nil {
		return g.Error(err, "could not read parquet rows")
	}

	ds.Inferred = true
	ds.Defer(func() { r.Close() })

	return
}

// ConsumeIcebergReader uses the provided reader to stream rows
func (ds *Datastream) ConsumeIcebergReader(uri string, sc FileStreamConfig) (err error) {
	props := g.MapToKVArr(sc.Props)
	r, err := NewIcebergReader(uri, props...)
	if err != nil {
		return g.Error(err, "could not create IcebergDuckDb")
	}

	sql := r.MakeQuery(sc)
	ds, err = r.Duck.Stream(sql, g.M("datastream", ds))
	if err != nil {
		return g.Error(err, "could not read iceberg rows")
	}

	ds.Defer(func() { r.Close() })

	return
}

// ConsumeDeltaReader uses the provided reader to stream rows
func (ds *Datastream) ConsumeDeltaReader(uri string, sc FileStreamConfig) (err error) {

	props := g.MapToKVArr(sc.Props)
	r, err := NewDeltaReader(uri, props...)
	if err != nil {
		return g.Error(err, "could not create DeltaReader")
	}

	sql := r.MakeQuery(sc)
	ds, err = r.Duck.Stream(sql, g.M("datastream", ds))
	if err != nil {
		return g.Error(err, "could not read delta rows")
	}

	ds.Inferred = true
	ds.Defer(func() { r.Close() })

	return
}

// ConsumeCsvReaderDuckDb uses the provided reader to stream rows
func (ds *Datastream) ConsumeCsvReaderDuckDb(uri string, sc FileStreamConfig) (err error) {

	props := g.MapToKVArr(sc.Props)
	r, err := NewCsvReaderDuckDb(uri, &ds.config, props...)
	if err != nil {
		return g.Error(err, "could not create CsvReaderDuckDb")
	}

	sc.DuckDBFilename = ds.Metadata.StreamURL.Key != ""
	sql := r.MakeQuery(sc)
	ds, err = r.Duck.Stream(sql, g.M("datastream", ds, "filename", sc.AddsFilenameColumn()))
	if err != nil {
		return g.Error(err, "could not read csv rows")
	}

	ds.Inferred = true
	ds.Defer(func() { r.Close() })

	return
}

// ConsumeAvroReaderSeeker uses the provided reader to stream rows
func (ds *Datastream) ConsumeAvroReaderSeeker(reader io.ReadSeeker) (err error) {
	a, err := NewAvroStream(reader, Columns{})
	if err != nil {
		return g.Error(err, "could create avro stream")
	}

	ds.Columns = a.Columns()
	ds.Inferred = ds.Columns.Sourced()
	ds.it = ds.NewIterator(ds.Columns, a.nextFunc)
	ds.SetFileURI()

	err = ds.Start()
	if err != nil {
		return g.Error(err, "could start datastream")
	}

	return
}

// ConsumeAvroReader uses the provided reader to stream rows
func (ds *Datastream) ConsumeAvroReader(reader io.Reader) (err error) {
	// need to write to temp file prior
	avroPath := path.Join(env.GetTempFolder(), g.NewTsID("avro.temp")+".avro")
	ds.Defer(func() { env.RemoveLocalTempFile(avroPath) })

	file, err := os.Create(avroPath)
	if err != nil {
		return g.Error(err, "Unable to create temp file: "+avroPath)
	}

	g.Debug("downloading to temp file on disk: %s", avroPath)
	bw, err := io.Copy(file, reader)
	if err != nil {
		return g.Error(err, "Unable to write to temp file: "+avroPath)
	}
	g.Debug("wrote %d bytes to %s", bw, avroPath)

	_, err = file.Seek(0, 0) // reset to beginning
	if err != nil {
		return g.Error(err, "Unable to seek to beginning of temp file: "+avroPath)
	}

	return ds.ConsumeAvroReaderSeeker(file)
}

// ConsumeSASReaderSeeker uses the provided reader to stream rows
func (ds *Datastream) ConsumeSASReaderSeeker(reader io.ReadSeeker) (err error) {
	s, err := NewSASStream(reader, Columns{})
	if err != nil {
		return g.Error(err, "could create SAS stream")
	}

	ds.Columns = s.Columns()
	ds.Inferred = false
	ds.it = ds.NewIterator(ds.Columns, s.nextFunc)
	ds.SetFileURI()

	err = ds.Start()
	if err != nil {
		return g.Error(err, "could start datastream")
	}

	return
}

// ConsumeSASReader uses the provided reader to stream rows
func (ds *Datastream) ConsumeSASReader(reader io.Reader) (err error) {
	// need to write to temp file prior
	sasPath := path.Join(env.GetTempFolder(), g.NewTsID("sas.temp")+".sas7bdat")
	ds.Defer(func() { env.RemoveLocalTempFile(sasPath) })

	file, err := os.Create(sasPath)
	if err != nil {
		return g.Error(err, "Unable to create temp file: "+sasPath)
	}

	g.Debug("downloading to temp file on disk: %s", sasPath)
	bw, err := io.Copy(file, reader)
	if err != nil {
		return g.Error(err, "Unable to write to temp file: "+sasPath)
	}
	g.Debug("wrote %d bytes to %s", bw, sasPath)

	_, err = file.Seek(0, 0) // reset to beginning
	if err != nil {
		return g.Error(err, "Unable to seek to beginning of temp file: "+sasPath)
	}

	return ds.ConsumeSASReaderSeeker(file)
}

// ConsumeSASReaderSeeker uses the provided reader to stream rows
func (ds *Datastream) ConsumeExcelReaderSeeker(reader io.ReadSeeker, props map[string]string) (err error) {
	data, err := NewExcelDataset(reader, props)
	if err != nil {
		return g.Error(err, "could read Excel data")
	}

	rows := MakeRowsChan()
	nextFunc := func(it *Iterator) bool {
		for it.Row = range rows {
			return true
		}
		return false
	}

	go func() {
		defer close(rows)
		for _, row := range data.Rows {
			rows <- row
		}
	}()

	ds.it.IsCasted = true
	ds.Columns = data.Columns
	ds.Inferred = data.Inferred
	ds.Sp = data.Sp
	ds.Sp.ds = ds
	ds.it = ds.NewIterator(ds.Columns, nextFunc)
	ds.SetFileURI()

	err = ds.Start()
	if err != nil {
		return g.Error(err, "could start datastream")
	}

	return
}

// ConsumeSASReader uses the provided reader to stream rows
func (ds *Datastream) ConsumeExcelReader(reader io.Reader, props map[string]string) (err error) {
	// need to write to temp file prior
	excelPath := path.Join(env.GetTempFolder(), g.NewTsID("excel.temp")+".xlsx")
	ds.Defer(func() { env.RemoveLocalTempFile(excelPath) })

	file, err := os.Create(excelPath)
	if err != nil {
		return g.Error(err, "Unable to create temp file: "+excelPath)
	}

	g.Debug("downloading to temp file on disk: %s", excelPath)
	bw, err := io.Copy(file, reader)
	if err != nil {
		return g.Error(err, "Unable to write to temp file: "+excelPath)
	}
	g.Debug("wrote %d bytes to %s", bw, excelPath)

	_, err = file.Seek(0, 0) // reset to beginning
	if err != nil {
		return g.Error(err, "Unable to seek to beginning of temp file: "+excelPath)
	}

	return ds.ConsumeExcelReaderSeeker(file, props)
}

// AddBytes add bytes as processed
func (ds *Datastream) AddBytes(b int64) {
	ds.Bytes.Add(cast.ToUint64(b))
}

// Records return rows of maps
func (ds *Datastream) Records() <-chan map[string]any {
	chnl := make(chan map[string]any, 1000)
	ds.WaitReady()

	fields := ds.GetFields(true)

	go func() {
		defer close(chnl)

		for row := range ds.Rows() {
			// get records
			rec := map[string]any{}

			for i, field := range fields {
				rec[field] = row[i]
			}
			chnl <- rec
		}
	}()

	return chnl
}

// Chunk splits the datastream into chunk datastreams (in sequence)
func (ds *Datastream) Chunk(limit uint64) (chDs chan *Datastream) {
	chDs = make(chan *Datastream)
	if limit == 0 {
		limit = 200000
	}

	go func() {
		defer close(chDs)
		nDs := NewDatastreamContext(ds.Context.Ctx, ds.Columns)
		chDs <- nDs

		defer func() { nDs.Close() }()

	loop:
		for row := range ds.Rows() {
			select {
			case <-nDs.Context.Ctx.Done():
				break loop
			default:
				nDs.Push(row)

				if atomic.LoadUint64(&nDs.Count) == limit {
					nDs.Close()
					nDs = NewDatastreamContext(ds.Context.Ctx, ds.Columns)
					chDs <- nDs
				}
			}
		}
		ds.SetEmpty()
	}()
	return
}

// Split splits the datastream into parallel datastreams
func (ds *Datastream) Split(numStreams ...int) (dss []*Datastream) {
	// TODO: Split freezes the flow in some situation, such as S3 -> PG.
	return []*Datastream{ds}

	conncurrency := lo.Ternary(
		os.Getenv("CONCURRENCY") != "",
		cast.ToInt(os.Getenv("CONCURRENCY")),
		runtime.NumCPU(),
	)
	if len(numStreams) > 0 {
		conncurrency = numStreams[0]
	}
	for i := 0; i < conncurrency; i++ {
		nDs := NewDatastreamContext(ds.Context.Ctx, ds.Columns)
		nDs.SetReady()
		dss = append(dss, nDs)
	}

	var nDs *Datastream
	go func() {
		defer ds.Close()
		i := 0
	loop:
		for row := range ds.Rows() {
			if i == len(dss) {
				i = 0 // cycle through datastreams
			}

			nDs = dss[i]
			select {
			case <-nDs.Context.Ctx.Done():
				break loop
			default:
				nDs.Push(row)
			}
			i++
		}

		for _, nDs := range dss {
			go nDs.Close()
		}
		ds.SetEmpty()
	}()
	return
}

func (ds *Datastream) Pause() {
	if ds.ArrowOnly {
		// The bounded record channel already holds the producer.
		ds.paused = true
		return
	}
	if ds.Ready && !ds.IsClosed() {
		g.Trace("pausing %s", ds.ID)
		ds.pauseChan <- struct{}{}
		ds.paused = true
	}
}

func (ds *Datastream) TryPause() bool {
	if ds.ArrowOnly {
		ds.paused = true
		return true
	}
	if ds.Ready && !ds.paused {
		g.Trace("try pausing %s", ds.ID)
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case ds.pauseChan <- struct{}{}:
			ds.paused = true
			return true
		case <-timer.C:
			g.DebugLow("could not pause %s", ds.ID)
			return false
		}
	}
	return false
}

// Unpause unpauses all streams
func (ds *Datastream) Unpause() {
	if ds.ArrowOnly {
		ds.paused = false
		return
	}
	if ds.paused {
		g.Trace("unpausing %s", ds.ID)
		ds.unpauseChan <- struct{}{}
		ds.paused = false
	}
}

// Shape changes the column types as needed, to the provided columns var
// It will cast the already wrongly casted rows, and not recast the
// correctly casted rows
func (ds *Datastream) Shape(columns Columns) (nDs *Datastream, err error) {
	batch := ds.LatestBatch()

	if batch == nil {
		batch = ds.NewBatch(ds.Columns)
	}

	err = batch.Shape(columns)

	return ds, err
}

// Map applies the provided function to every row
// and returns the result
func (ds *Datastream) Map(newColumns Columns, transf func([]any) []any) (nDs *Datastream) {

	rows := MakeRowsChan()
	nextFunc := func(it *Iterator) bool {
		for it.Row = range rows {
			return true
		}
		return false
	}
	nDs = NewDatastreamIt(ds.Context.Ctx, newColumns, nextFunc)
	ds.it.IsCasted = true
	ds.Inferred = true

	go func() {
		defer close(rows)
		for batch0 := range ds.BatchChan {
			for row := range batch0.Rows() {
				rows <- transf(row)
			}
		}
	}()

	err := nDs.Start()
	if err != nil {
		ds.Context.CaptureErr(err)
	}

	return nDs
}

// NewCsvBytesChnl returns a channel yield chunk of bytes of csv
func (ds *Datastream) NewCsvBytesChnl(sc StreamConfig) (dataChn chan *[]byte) {
	dataChn = make(chan *[]byte, 100)

	go func() {
		defer close(dataChn)
		for {
			reader := ds.NewCsvReader(sc)
			data, err := io.ReadAll(reader)
			if err != nil {
				ds.Context.CaptureErr(g.Error(err, "Error io.ReadAll(reader)"))
				ds.Context.Cancel()
				return
			}
			dataChn <- &data
		}
	}()
	return dataChn
}

// NewCsvBufferReader creates a Reader with limit. If limit == 0, then read all rows.
func (ds *Datastream) NewCsvBufferReader(sc StreamConfig) *bytes.Reader {
	reader := ds.NewCsvReader(sc)
	data, err := io.ReadAll(reader) // puts data in memory
	if err != nil {
		ds.Context.CaptureErr(g.Error(err, "Error io.ReadAll(reader)"))
	}
	return bytes.NewReader(data)
}

// NewCsvBufferReaderChnl provides a channel of readers as the limit is reached
// data is read in memory, whereas NewCsvReaderChnl does not hold in memory
func (ds *Datastream) NewCsvBufferReaderChnl(sc StreamConfig) (readerChn chan *bytes.Reader) {

	readerChn = make(chan *bytes.Reader) // not buffered, will block if receiver isn't ready

	go func() {
		defer close(readerChn)
		for !ds.empty {
			readerChn <- ds.NewCsvBufferReader(sc)
		}
	}()

	return readerChn
}

type BatchReader struct {
	Batch   *Batch
	Columns Columns
	Reader  io.Reader
	Counter int64
}

// NewCsvReaderChnl provides a channel of readers as the limit is reached
// each channel flows as fast as the consumer consumes
func (ds *Datastream) NewCsvReaderChnl(sc StreamConfig) (readerChn chan *BatchReader) {
	readerChn = make(chan *BatchReader, 100)

	pipeR, pipeW := io.Pipe()

	tbw := int64(0)

	mux := ds.Context.Mux
	df := ds.Df()
	if df != nil {
		mux = df.Context.Mux
	}
	_ = mux

	go func() {
		var w *csv.Writer
		var br *BatchReader

		sp := NewStreamProcessor()
		sp.Config = sc

		defer close(readerChn)

		nextPipe := func(batch *Batch) error {

			pipeW.Close() // close the prior reader?
			tbw = 0       // reset

			// new reader
			pipeR, pipeW = io.Pipe()
			w = csv.NewWriterSize(pipeW, 40960*10)
			w.Comma = ","
			if sp.Config.Delimiter != "" {
				w.Comma = sp.Config.Delimiter
			}

			if sp.Config.Header {
				bw, err := w.Write(batch.Columns.Names(false, true))
				tbw = tbw + cast.ToInt64(bw)
				if err != nil {
					err = g.Error(err, "error writing header")
					ds.Context.CaptureErr(g.Error(err, "error writing header"))
					ds.Context.Cancel()
					pipeW.Close()
					return err
				}
			}

			br = &BatchReader{batch, batch.Columns, pipeR, 0}
			readerChn <- br

			return nil
		}

		for batch := range ds.BatchChan {

			if batch.ColumnsChanged() || batch.IsFirst() {
				err := nextPipe(batch)
				if err != nil {
					ds.Context.CaptureErr(err)
					return
				}
			}

			for row0 := range batch.Rows() {
				// g.PP(batch.Columns.MakeRec(row0))
				br.Counter++
				// convert to csv string
				row := make([]string, len(row0))
				for i, val := range row0 {
					row[i] = sp.CastToStringCSV(i, val, batch.Columns[i].Type)
				}
				mux.Lock()

				bw, err := w.Write(row)
				tbw = tbw + cast.ToInt64(bw)
				if err != nil {
					ds.Context.CaptureErr(g.Error(err, "error writing row"))
					ds.Context.Cancel()
					pipeW.Close()
					return
				}
				w.Flush()
				mux.Unlock()

				if (sc.FileMaxRows > 0 && br.Counter >= sc.FileMaxRows) || (sc.FileMaxBytes > 0 && tbw >= sc.FileMaxBytes) {
					err = nextPipe(batch)
					if err != nil {
						ds.Context.CaptureErr(err)
						return
					}
				}
			}

			w.Flush()
		}

		pipeW.Close()

	}()

	return readerChn
}

// encodeRowAsJSONObject serializes a row as a JSON object with keys in
// columns order. Using map+json.Marshal would sort keys alphabetically
// and undo any column ordering chosen via `select`. JSON-typed string
// values are decoded so they appear as nested JSON, not quoted strings.
func encodeRowAsJSONObject(row []any, columns Columns) ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, val := range row {
		if i >= len(columns) {
			break
		}
		name := columns[i].Name
		if sVal, ok := val.(string); ok && columns[i].Type.IsJSON() {
			if looksLikeJson(sVal) {
				var v any
				if err := g.Unmarshal(sVal, &v); err == nil {
					val = v
				}
			} else if sVal == "null" {
				val = nil
			}
		}
		if i > 0 {
			buf.WriteByte(',')
		}
		keyJSON, err := json.Marshal(name)
		if err != nil {
			return nil, g.Error(err, "error marshaling key %s", name)
		}
		buf.Write(keyJSON)
		buf.WriteByte(':')
		valJSON, err := json.Marshal(val)
		if err != nil {
			return nil, g.Error(err, "error marshaling value for %s", name)
		}
		buf.Write(valJSON)
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

func (ds *Datastream) NewJsonReaderChnl(sc StreamConfig) (readerChn chan *io.PipeReader) {
	readerChn = make(chan *io.PipeReader, 100)

	pipe := g.NewPipe()
	firstRec := true

	readerChn <- pipe.Reader
	tbw := int64(0)

	go func() {
		defer close(readerChn)

		c := int64(0) // local counter

		bw, _ := pipe.Writer.Write([]byte("["))
		tbw = tbw + cast.ToInt64(bw)

		for batch := range ds.BatchChan {
			for row0 := range batch.Rows() {
				c++

				b, err := encodeRowAsJSONObject(row0, batch.Columns)
				if err != nil {
					ds.Context.CaptureErr(g.Error(err, "error marshaling rec"))
					ds.Context.Cancel()
					pipe.Writer.Close()
					return
				}

				if !firstRec {
					bw, _ := pipe.Writer.Write([]byte{','}) // comma in between records
					tbw = tbw + cast.ToInt64(bw)
				} else {
					firstRec = false
				}

				bw, err := pipe.Writer.Write(b)
				tbw = tbw + cast.ToInt64(bw)
				if err != nil {
					ds.Context.CaptureErr(g.Error(err, "error writing row"))
					ds.Context.Cancel()
					pipe.Writer.Close()
					return
				}

				if (sc.FileMaxRows > 0 && c >= sc.FileMaxRows) || (sc.FileMaxBytes > 0 && tbw >= sc.FileMaxBytes) {
					pipe.Writer.Write([]byte("]")) // close bracket
					pipe.Writer.Close()            // close the prior reader?
					tbw = 0                        // reset

					// new reader
					c = 0
					firstRec = true
					pipe = g.NewPipe()
					readerChn <- pipe.Reader
					bw, _ := pipe.Writer.Write([]byte("["))
					tbw = tbw + cast.ToInt64(bw)
				}
			}
		}

		pipe.Writer.Write([]byte("]")) // close bracket
		pipe.Writer.Close()
	}()

	return readerChn
}

// NewGeojsonReaderChnl creates a GeoJSON FeatureCollection reader from datastream rows.
// Requires a column with type "geometry" to be specified in the columns section. If not provided, it will fallback to "geometry".
// The geometry column becomes the Feature geometry, all other columns become Feature properties.
func (ds *Datastream) NewGeojsonReaderChnl(sc StreamConfig) (readerChn chan *io.PipeReader) {
	readerChn = make(chan *io.PipeReader, 100)

	// Find the geometry column name from config columns if provided
	var geometryColName string
	for _, configCol := range ds.Columns {
		if configCol.Type == GeometryType {
			geometryColName = configCol.Name
			break
		}
	}

	// Fallback to default column name"geometry" if not provided in config
	if geometryColName == "" {
		geometryColName = "geometry"
	}

	// Get the geometry column by name to get its position
	geometryCol := ds.Columns.GetColumn(geometryColName)
	if geometryCol == nil {
		ds.Context.CaptureErr(g.Error("geometry column '%s' not found in query result", geometryColName))
		return ds.NewJsonReaderChnl(sc)
	}

	geometryColIdx := geometryCol.Position - 1
	if geometryColIdx < 0 || geometryColIdx >= len(ds.Columns) {
		ds.Context.CaptureErr(g.Error("geometry column '%s' has invalid position", geometryColName))
		return ds.NewJsonReaderChnl(sc)
	}

	g.Debug("NewGeojsonReaderChnl: geometry column: %s (index: %d)", geometryColName, geometryColIdx)
	return ds.newGeojsonFromRowsReaderChnl(sc, geometryColIdx)
}

// convertGeometryToGeoJSON converts PostGIS geometry to GeoJSON.
// PostGIS returns geometry as hex-encoded EWKB string or []byte. Unmarshals as EWKB (with SRID),
// falls back to standard WKB if needed, then marshals to GeoJSON.
// Returns json.RawMessage to avoid double marshaling.
func convertGeometryToGeoJSON(val any) any {
	if val == nil {
		return nil
	}

	var bVal []byte
	switch v := val.(type) {
	case []byte:
		bVal = v
	case string:
		// PostGIS returns hex-encoded WKB (may have "\x" or "0x" prefix)
		hexStr := strings.TrimPrefix(strings.TrimPrefix(v, "\\x"), "0x")
		var err error
		bVal, err = hex.DecodeString(hexStr)
		if err != nil {
			g.Debug("convertGeometryToGeoJSON: failed to decode hex string: %v", err)
			return nil
		}
	default:
		g.Debug("convertGeometryToGeoJSON: geometry value is not []byte or string, type is %T", val)
		return nil
	}

	if len(bVal) == 0 {
		g.Debug("convertGeometryToGeoJSON: geometry value is empty")
		return nil
	}

	// Try EWKB first (PostGIS uses EWKB with SRID), fall back to standard WKB
	geom, err := ewkb.Unmarshal(bVal)
	if err != nil {
		g.Debug("convertGeometryToGeoJSON: EWKB unmarshal failed: %v, trying WKB", err)
		geom, err = wkb.Unmarshal(bVal)
		if err != nil {
			g.Debug("convertGeometryToGeoJSON: WKB unmarshal also failed: %v", err)
			return nil
		}
	}

	geoJSONBytes, err := geojson.Marshal(geom)
	if err != nil {
		return nil
	}

	return json.RawMessage(geoJSONBytes)
}

// newGeojsonFromRowsReaderChnl builds a GeoJSON FeatureCollection from datastream rows.
// Each row becomes a Feature: geometry column becomes geometry, other columns become properties.
func (ds *Datastream) newGeojsonFromRowsReaderChnl(sc StreamConfig, geometryColIdx int) (readerChn chan *io.PipeReader) {
	readerChn = make(chan *io.PipeReader, 100)
	pipe := g.NewPipe()
	readerChn <- pipe.Reader
	firstFeature := true

	go func() {
		defer close(readerChn)
		pipe.Writer.Write([]byte(`{"type":"FeatureCollection","features":[`))

		rowCount := 0
		for batch := range ds.BatchChan {
			for row0 := range batch.Rows() {
				rowCount++
				if !firstFeature {
					pipe.Writer.Write([]byte{','})
				}
				firstFeature = false

				feature := g.M()
				feature["type"] = "Feature"

				// Convert geometry column to GeoJSON
				var geometry any
				if geometryColIdx < len(row0) && row0[geometryColIdx] != nil {
					geometry = convertGeometryToGeoJSON(row0[geometryColIdx])
				}
				feature["geometry"] = geometry

				// All other columns become Feature properties
				properties := g.M()
				for i, val := range row0 {
					if i != geometryColIdx && i < len(ds.Columns) {
						properties[ds.Columns[i].Name] = val
					}
				}
				feature["properties"] = properties

				// Marshal feature to JSON
				featureBytes, err := json.Marshal(feature)
				if err != nil {
					ds.Context.CaptureErr(g.Error(err, "error marshaling feature"))
					pipe.Writer.Close()
					return
				}

				_, err = pipe.Writer.Write(featureBytes)
				if err != nil {
					ds.Context.CaptureErr(g.Error(err, "error writing feature"))
					pipe.Writer.Close()
					return
				}
			}
		}

		// Write FeatureCollection closing
		pipe.Writer.Write([]byte(`]}`))
		pipe.Writer.Close()
	}()

	return readerChn
}

// writeJsonRecord writes a single JSON record (helper for fallback case)
func (ds *Datastream) writeJsonRecord(writer io.Writer, cols Columns, row0 []any, addComma bool) {
	if addComma {
		writer.Write([]byte{','})
	}

	rec := g.M()
	for i, val := range row0 {
		if sVal, ok := val.(string); ok && cols[i].Type.IsJSON() {
			if looksLikeJson(sVal) {
				var v any
				if err := g.Unmarshal(sVal, &v); err == nil {
					val = v
				}
			} else if sVal == "null" {
				val = nil
			}
		}
		rec[cols.Names()[i]] = val
	}

	b, err := json.Marshal(rec)
	if err != nil {
		ds.Context.CaptureErr(g.Error(err, "error marshaling rec"))
		return
	}
	writer.Write(b)
}

// NewJsonLinesReaderChnl provides a channel of readers as the limit is reached
// each channel flows as fast as the consumer consumes
func (ds *Datastream) NewJsonLinesReaderChnl(sc StreamConfig) (readerChn chan *io.PipeReader) {
	readerChn = make(chan *io.PipeReader, 100)

	pipe := g.NewPipe()

	readerChn <- pipe.Reader
	tbw := int64(0)

	go func() {
		defer close(readerChn)

		c := int64(0) // local counter

		for batch := range ds.BatchChan {
			for row0 := range batch.Rows() {
				c++

				b, err := encodeRowAsJSONObject(row0, batch.Columns)
				if err != nil {
					ds.Context.CaptureErr(g.Error(err, "error marshaling rec"))
					ds.Context.Cancel()
					pipe.Writer.Close()
					return
				}

				bw, err := pipe.Writer.Write(append(b, '\n'))
				tbw = tbw + cast.ToInt64(bw)
				if err != nil {
					ds.Context.CaptureErr(g.Error(err, "error writing row"))
					ds.Context.Cancel()
					pipe.Writer.Close()
					return
				}

				if (sc.FileMaxRows > 0 && c >= sc.FileMaxRows) || (sc.FileMaxBytes > 0 && tbw >= sc.FileMaxBytes) {
					pipe.Writer.Close() // close the prior reader?
					tbw = 0             // reset

					// new reader
					c = 0
					pipe = g.NewPipe()
					readerChn <- pipe.Reader
				}
			}
		}
		pipe.Writer.Close()
	}()

	return readerChn
}

// closeArrowWriter closes aw, aborting the flush if the stream context is
// cancelled. Without this, a consumer that stops reading mid-batch (duckdb's
// read_arrow) leaves the flush blocked on the pipe with no reader forever.
func (ds *Datastream) closeArrowWriter(aw *ArrowWriter, pipeW *io.PipeWriter) error {
	done := make(chan error, 1)
	go func() { done <- aw.Close() }()

	select {
	case err := <-done:
		return err
	case <-ds.Context.Ctx.Done():
		if pipeW != nil {
			pipeW.CloseWithError(ds.Context.Ctx.Err()) // unblock the flush
		}
		<-done // it returns once the pipe is broken
		return ds.Context.Ctx.Err()
	}
}

// countWriter adds the bytes it writes to n.
type countWriter struct {
	w io.Writer
	n *int64
}

func (cw *countWriter) Write(p []byte) (int, error) {
	n, err := cw.w.Write(p)
	*cw.n += int64(n)
	return n, err
}

// NewArrowReaderChnl provides a channel of readers as the limit is reached
// each channel flows as fast as the consumer consumes
func (ds *Datastream) NewArrowReaderChnl(sc StreamConfig) (readerChn chan *BatchReader) {
	readerChn = make(chan *BatchReader, 100)

	pipeR, pipeW := io.Pipe()

	tbw := int64(0)

	go func() {
		var aw *ArrowWriter
		var br *BatchReader
		var err error
		var warnedWide bool

		defer close(readerChn)

		nextPipe := func(batch *Batch) error {
			if aw != nil {
				// Closing flushes the tail of the batch into the prior pipe. If the
				// consumer already stopped reading (duckdb's read_arrow stops once
				// it has what it needs), that write blocks forever, so unblock it
				// when the stream context is cancelled.
				if err := ds.closeArrowWriter(aw, pipeW); err != nil {
					return g.Error(err, "could not close arrow writer")
				}
			}

			if pipeW != nil {
				pipeW.Close() // close the prior writer after arrow writer is closed
			}
			tbw = 0 // reset

			// new reader
			pipeR, pipeW = io.Pipe()

			columns := batch.Columns
			if sc.MaxDecPrecision > 0 {
				var wide []string
				columns, wide = columns.FileDecimals().DecimalsAsString(sc.MaxDecPrecision)
				if len(wide) > 0 && !warnedWide {
					g.Warn("these columns have a decimal above %d digits, so they are written as strings: %s", sc.MaxDecPrecision, strings.Join(wide, ", "))
					warnedWide = true
				}
			}

			br = &BatchReader{batch, columns, pipeR, 0}
			readerChn <- br

			// the writer sends bytes at each flush, so FileMaxBytes counts the
			// buffered rows when they are flushed
			aw, err = NewArrowWriter(&countWriter{w: pipeW, n: &tbw}, columns)
			if err != nil {
				return g.Error(err, "could not create arrow writer")
			}

			return nil
		}

		for batch := range ds.BatchChan {
			if batch.ColumnsChanged() || batch.IsFirst() {
				err := nextPipe(batch)
				if err != nil {
					ds.Context.CaptureErr(err)
					return
				}
			}

			for row := range batch.Rows() {
				err := aw.WriteRow(row)
				if err != nil {
					ds.Context.CaptureErr(g.Error(err, "error writing row"))
					ds.Context.Cancel()
					pipeW.Close()
					return
				}

				br.Counter++

				if (sc.FileMaxRows > 0 && br.Counter >= sc.FileMaxRows) || (sc.FileMaxBytes > 0 && tbw >= sc.FileMaxBytes) {
					err = nextPipe(batch)
					if err != nil {
						ds.Context.CaptureErr(err)
						return
					}
				}
			}
		}

		if aw != nil {
			err := aw.Close()
			if err != nil {
				ds.Context.CaptureErr(g.Error(err, "could not close final arrow writer"))
			}
		}
		if pipeW != nil {
			pipeW.Close()
		}

	}()

	return readerChn
}

// NewParquetArrowReaderChnl provides a channel of readers as the limit is reached
// each channel flows as fast as the consumer consumes
// WARN: Not using this one since it doesn't write Decimals properly.
func (ds *Datastream) NewParquetArrowReaderChnl(sc StreamConfig) (readerChn chan *BatchReader) {
	readerChn = make(chan *BatchReader, 100)

	pipeR, pipeW := io.Pipe()

	tbw := int64(0)

	go func() {
		var pw *ParquetArrowWriter
		var br *BatchReader
		var err error

		defer close(readerChn)

		nextPipe := func(batch *Batch) error {
			if pw != nil {
				pw.Close()
			}

			pipeW.Close() // close the prior reader?
			tbw = 0       // reset

			// new reader
			pipeR, pipeW = io.Pipe()

			br = &BatchReader{batch, batch.Columns, pipeR, 0}
			readerChn <- br

			// default compression is snappy
			codec := parquetCodec(sc.Compression)

			pw, err = NewParquetArrowWriter(pipeW, ds.Columns, codec)
			if err != nil {
				return g.Error(err, "could not create parquet writer")
			}

			return nil
		}

		for batch := range ds.BatchChan {
			if batch.ColumnsChanged() || batch.IsFirst() {
				err := nextPipe(batch)
				if err != nil {
					ds.Context.CaptureErr(err)
					return
				}
				if batch.IsFirst() {
					g.Debug("arrow parquet %s", pw.arrowSchema.String())
				}
			}

			for row := range batch.Rows() {
				err := pw.WriteRow(row)
				if err != nil {
					ds.Context.CaptureErr(g.Error(err, "error writing row"))
					ds.Context.Cancel()
					pipeW.Close()
					return
				}

				br.Counter++

				if (sc.FileMaxRows > 0 && br.Counter >= sc.FileMaxRows) || (sc.FileMaxBytes > 0 && tbw >= sc.FileMaxBytes) {
					err = nextPipe(batch)
					if err != nil {
						ds.Context.CaptureErr(err)
						return
					}
				}
			}
		}

		if pw != nil {
			pw.Close()
		}

		pipeW.Close()

	}()

	return readerChn
}

// parquetCodec maps a Sling compressor to a parquet compression codec.
func parquetCodec(compression CompressorType) arrowCompress.Compression {
	switch compression {
	case SnappyCompressorType:
		return arrowCompress.Codecs.Snappy
	case ZStandardCompressorType:
		return arrowCompress.Codecs.Zstd
	case GzipCompressorType:
		return arrowCompress.Codecs.Gzip
	case NoneCompressorType:
		return arrowCompress.Codecs.Uncompressed
	}
	return arrowCompress.Codecs.Snappy // default
}

// NewParquetRecordChnl provides a channel of Parquet readers built straight
// from the records of an Arrow stream. No row is built and no builder is
// refilled: the record's buffers go to the writer as they are.
//
// FileMaxRows splits a record with a zero-copy slice, so part row counts are
// exact. FileMaxBytes is approximate: the writer rolls over at the first
// record boundary after the written bytes pass the limit, since the final
// compressed size is only known after the write.
func (ds *Datastream) NewParquetRecordChnl(sc StreamConfig) (readerChn chan *BatchReader) {
	readerChn = make(chan *BatchReader, 100)
	rs := ds.rs

	go func() {
		defer close(readerChn)

		if rs == nil {
			ds.Context.CaptureErr(g.Error("arrow lane: no record stream"))
			return
		}

		pipeR, pipeW := io.Pipe()
		codec := parquetCodec(sc.Compression)
		// The writer schema comes from the first record, not rs.Schema: the
		// stream schema is the reader's, while the records may already carry
		// the target columns (an added audit column, for one). Driver
		// extension types are unwrapped to the storage type the arrays carry.
		var recordSchema *arrow.Schema

		var pw *ParquetArrowWriter
		var br *BatchReader
		partBytes := int64(0)
		partRows := int64(0)

		nextPipe := func() error {
			if pw != nil {
				if err := pw.Close(); err != nil {
					return g.Error(err, "could not close parquet writer")
				}
			}
			pipeW.Close()
			partBytes, partRows = 0, 0

			pipeR, pipeW = io.Pipe()
			br = &BatchReader{Columns: ds.Columns, Reader: pipeR, Counter: 0}
			readerChn <- br

			var err error
			pw, err = NewParquetArrowWriterFromSchema(pipeW, recordSchema, codec)
			if err != nil {
				// the reader on this pipe must not be left waiting
				pipeW.CloseWithError(err)
				return g.Error(err, "could not create parquet writer")
			}
			return nil
		}

		for {
			rec, ok := rs.Next()
			if !ok {
				break
			}

			if recordSchema == nil {
				recordSchema = unwrapSchemaExtensions(rec.Schema())
				if err := nextPipe(); err != nil {
					rec.Release()
					ds.Context.CaptureErr(err)
					pipeW.CloseWithError(err)
					return
				}
			}

			// extension arrays are replaced by the storage arrays the writer
			// schema declares, and field metadata is aligned with it
			if unwrapped, err := unwrapRecordExtensions(rec, recordSchema); err != nil {
				rec.Release()
				ds.Context.CaptureErr(g.Error(err, "could not align arrow record"))
				pipeW.CloseWithError(err)
				return
			} else if unwrapped != rec {
				rec.Release()
				rec = unwrapped
			}

			rows := rec.NumRows()
			for offset := int64(0); offset < rows; {
				if sc.FileMaxRows > 0 && partRows >= sc.FileMaxRows {
					if err := nextPipe(); err != nil {
						rec.Release()
						ds.Context.CaptureErr(err)
						pipeW.CloseWithError(err)
						return
					}
				}

				chunk := rows - offset
				if sc.FileMaxRows > 0 && partRows+chunk > sc.FileMaxRows {
					chunk = sc.FileMaxRows - partRows
				}

				var part arrow.RecordBatch
				if chunk == rows {
					rec.Retain()
					part = rec
				} else {
					part = rec.NewSlice(offset, offset+chunk)
				}

				err := pw.WriteRecord(part)
				partBytes += TotalRecordSize(part)
				part.Release()
				if err != nil {
					rec.Release()
					ds.Context.CaptureErr(g.Error(err, "could not write parquet record"))
					pipeW.CloseWithError(err)
					return
				}

				br.Counter += chunk
				partRows += chunk
				offset += chunk
			}
			rec.Release()

			// roll over at the first record boundary after the byte limit
			if sc.FileMaxBytes > 0 && partBytes >= sc.FileMaxBytes {
				if err := nextPipe(); err != nil {
					ds.Context.CaptureErr(err)
					pipeW.CloseWithError(err)
					return
				}
			}
		}

		if pw != nil {
			if err := pw.Close(); err != nil {
				ds.Context.CaptureErr(g.Error(err, "could not close parquet writer"))
			}
		}
		if pipeW != nil {
			pipeW.Close()
		}
	}()

	return readerChn
}

// NewArrowRecordChnl provides a channel of Arrow IPC readers built straight
// from the records of an Arrow stream. Same shape as NewParquetRecordChnl.
func (ds *Datastream) NewArrowRecordChnl(sc StreamConfig) (readerChn chan *BatchReader) {
	readerChn = make(chan *BatchReader, 100)
	rs := ds.rs

	go func() {
		defer close(readerChn)

		if rs == nil {
			ds.Context.CaptureErr(g.Error("arrow lane: no record stream"))
			return
		}

		pipeR, pipeW := io.Pipe()

		var aw *ArrowWriter
		var br *BatchReader
		partRows := int64(0)

		nextPipe := func() error {
			if aw != nil {
				if err := ds.closeArrowWriter(aw, pipeW); err != nil {
					return g.Error(err, "could not close arrow writer")
				}
			}
			pipeW.Close()
			partRows = 0

			pipeR, pipeW = io.Pipe()
			br = &BatchReader{Columns: ds.Columns, Reader: pipeR, Counter: 0}
			readerChn <- br

			var err error
			// the IPC file format, as the row path writes: the file writer
			// counts its own offsets, so a pipe is enough for the footer
			aw, err = NewArrowWriter(pipeW, ds.Columns)
			if err != nil {
				return g.Error(err, "could not create arrow writer")
			}
			return nil
		}

		if err := nextPipe(); err != nil {
			ds.Context.CaptureErr(err)
			pipeW.CloseWithError(err)
			return
		}

		for {
			rec, ok := rs.Next()
			if !ok {
				break
			}

			if unwrapped, err := unwrapRecordExtensions(rec, aw.arrowSchema); err != nil {
				rec.Release()
				ds.Context.CaptureErr(g.Error(err, "could not align arrow record"))
				pipeW.CloseWithError(err)
				return
			} else if unwrapped != rec {
				rec.Release()
				rec = unwrapped
			}

			rows := rec.NumRows()
			for offset := int64(0); offset < rows; {
				if sc.FileMaxRows > 0 && partRows >= sc.FileMaxRows {
					if err := nextPipe(); err != nil {
						rec.Release()
						ds.Context.CaptureErr(err)
						return
					}
				}

				chunk := rows - offset
				if sc.FileMaxRows > 0 && partRows+chunk > sc.FileMaxRows {
					chunk = sc.FileMaxRows - partRows
				}

				var part arrow.RecordBatch
				if chunk == rows {
					rec.Retain()
					part = rec
				} else {
					part = rec.NewSlice(offset, offset+chunk)
				}

				err := aw.WriteRecord(part)
				part.Release()
				if err != nil {
					rec.Release()
					err = g.Error(err, "could not write arrow record")
					ds.Context.CaptureErr(err)
					pipeW.CloseWithError(err)
					return
				}

				br.Counter += chunk
				partRows += chunk
				offset += chunk
			}
			rec.Release()
		}

		if aw != nil {
			if err := aw.Close(); err != nil {
				ds.Context.CaptureErr(g.Error(err, "could not close arrow writer"))
			}
		}
		pipeW.Close()
	}()

	return readerChn
}

func (ds *Datastream) NewExcelReaderChnl(sc StreamConfig) (readerChn chan *BatchReader) {
	readerChn = make(chan *BatchReader, 100)
	xls := NewExcel()

	if sc.Sheet == "" {
		sc.Sheet = "Sheet1"
	}

	err := xls.WriteSheet(sc.Sheet, ds, "overwrite")
	if err != nil {
		ds.Context.CaptureErr(g.Error(err, "error writing sheet"))
		close(readerChn) // nothing will be sent, do not leave the consumer waiting
		return
	}

	pipeR, pipeW := io.Pipe()

	go func() {
		defer close(readerChn)

		br := &BatchReader{ds.CurrentBatch, ds.Columns, pipeR, 0}
		readerChn <- br

		err = xls.WriteToWriter(pipeW)
		if err != nil {
			ds.Context.CaptureErr(g.Error(err, "error writing to excel file"))
		}

		pipeW.Close()
	}()

	return

}

// NewParquetReaderChnl provides a channel of readers as the limit is reached
// each channel flows as fast as the consumer consumes
func (ds *Datastream) NewParquetReaderChnl(sc StreamConfig) (readerChn chan *BatchReader) {
	readerChn = make(chan *BatchReader, 100)

	pipeR, pipeW := io.Pipe()

	tbw := int64(0)

	go func() {
		var pw *ParquetWriter
		var br *BatchReader
		var err error

		defer close(readerChn)

		nextPipe := func(batch *Batch) error {
			if pw != nil {
				pw.Close()
			}

			pipeW.Close() // close the prior reader?
			tbw = 0       // reset

			// new reader
			pipeR, pipeW = io.Pipe()

			br = &BatchReader{batch, batch.Columns, pipeR, 0}
			readerChn <- br

			// default compression is snappy
			var codec compress.Codec
			codec = &parquet.Snappy

			switch sc.Compression {
			case SnappyCompressorType:
				codec = &parquet.Snappy
			case ZStandardCompressorType:
				codec = &parquet.Zstd
			case GzipCompressorType:
				codec = &parquet.Gzip
			case NoneCompressorType:
				codec = &parquet.Uncompressed
			}

			pw, err = NewParquetWriterMap(pipeW, batch.Columns, codec)
			if err != nil {
				return g.Error(err, "could not create parquet writer")
			}

			return nil
		}

		for batch := range ds.BatchChan {
			if batch.ColumnsChanged() || batch.IsFirst() {
				err := nextPipe(batch)
				if err != nil {
					ds.Context.CaptureErr(err)
					return
				}
			}

			for row := range batch.Rows() {

				err := pw.WriteRec(row)
				if err != nil {
					ds.Context.CaptureErr(g.Error(err, "error writing row"))
					ds.Context.Cancel()
					pipeW.Close()
					return
				}

				br.Counter++

				if (sc.FileMaxRows > 0 && br.Counter >= sc.FileMaxRows) || (sc.FileMaxBytes > 0 && tbw >= sc.FileMaxBytes) {
					err = nextPipe(batch)
					if err != nil {
						ds.Context.CaptureErr(err)
						return
					}
				} else if sc.FileMaxRows == 0 && br.Counter == 10000000 {
					// memory can build up when writing a large dataset to a single parquet file
					// https://github.com/slingdata-io/sling-cli/issues/351
					g.Warn("writing a large dataset to a single parquet file can cause memory build-up. If memory consumption is high, try writing to multiple parquet files instead of one, with the file_max_rows target option.")
				}
			}
		}

		if pw != nil {
			pw.Close()
		}
		pipeW.Close()

	}()

	return readerChn
}

// NewCsvReader creates a Reader with limit. If limit == 0, then read all rows.
func (ds *Datastream) NewCsvReader(sc StreamConfig) *io.PipeReader {
	return ds.csvReader(nil, sc) // nil: take the next batch
}

// NewCsvReader reads the rows of this batch. Use it in a loop over BatchChan.
func (b *Batch) NewCsvReader(sc StreamConfig) *io.PipeReader {
	return b.ds.csvReader(b, sc)
}

func (ds *Datastream) csvReader(batch *Batch, sc StreamConfig) *io.PipeReader {
	pipeR, pipeW := io.Pipe()

	tbw := int64(0)
	go func() {
		defer pipeW.Close()

		sp := NewStreamProcessor()
		sp.Config = sc // override with provided config

		// only process one batch
		if batch == nil {
			select {
			case batch = <-ds.BatchChan: // nil when the stream is already closed
			default:
			}
		}
		if batch == nil {
			batch = ds.LatestBatch()
		}
		if batch == nil {
			return
		}

		c := int64(0) // local counter
		w := csv.NewWriterSize(pipeW, 40960*10)
		w.Comma = ","
		if sp.Config.Delimiter != "" {
			w.Comma = sp.Config.Delimiter
		}

		if sp.Config.Header {
			bw, err := w.Write(batch.Columns.Names(false, true))
			tbw = tbw + cast.ToInt64(bw)
			if err != nil {
				ds.Context.CaptureErr(g.Error(err, "error writing header"))
				ds.Context.Cancel()
			}
		}

		for row0 := range batch.Rows() {
			c++
			// convert to csv string
			row := make([]string, len(row0))
			for i, val := range row0 {
				row[i] = sp.CastToStringCSV(i, val, ds.Columns[i].Type)
			}
			bw, err := w.Write(row)
			tbw = tbw + cast.ToInt64(bw)
			if err != nil {
				ds.Context.CaptureErr(g.Error(err, "error writing row"))
				ds.Context.Cancel()
				break
			}
			w.Flush()

			if (sc.FileMaxRows > 0 && c >= sc.FileMaxRows) || (sc.FileMaxBytes > 0 && tbw >= sc.FileMaxBytes) {
				return // close reader if limit is reached
			}
		}

	}()

	return pipeR
}

func (it *Iterator) Ds() *Datastream {
	return it.ds
}

func (it *Iterator) close() {
	it.Closed = true
}

func (it *Iterator) addNewColumns(newRowLen int) {
	mux := it.ds.Context.Mux
	if df := it.ds.Df(); df != nil {
		mux = df.Context.Mux
	}

	mux.Lock()

	for len(it.ds.Columns) < newRowLen {
		before := len(it.ds.Columns)
		newColName := g.F("col_%d", before+1)
		it.ds.AddColumns(Columns{Column{
			Name:     newColName,
			Type:     StringType,
			Position: before + 1,
		}}, false)
		if len(it.ds.Columns) == before {
			// Real header already named col_N — force unique.
			it.ds.AddColumns(Columns{Column{
				Name:     g.F("col_%d_%s", before+1, g.RandSuffix("", 4)),
				Type:     StringType,
				Position: before + 1,
			}}, false)
			if len(it.ds.Columns) == before {
				break // avoid infinite loop; caller is bounds-safe
			}
		}
	}
	mux.Unlock()
}

// BelowEqualIncrementalVal evaluates the incremental value against the incrementalCol
// this is used when the stream is a file with incremental mode
// (unable to filter at source like a database)
// it.incrementalVal and it.incrementalColI need to be set
func (it *Iterator) BelowEqualIncrementalVal() bool {

	if it.incrementalVal == nil || it.incrementalCol == "" {
		// no incremental val or col
		return false
	} else if it.incrementalColI == -1 {
		if col := it.ds.Columns.GetColumn(it.incrementalCol); col != nil {
			it.incrementalColI = col.Position - 1
		}
	}

	if it.incrementalColI == -1 || it.incrementalColI > len(it.ds.Columns) {
		// column index exceeds
		it.Context.CaptureErr(g.Error("unable to get it.incrementalCol: %d (len(it.ds.Columns) = %d)", it.incrementalColI, len(it.ds.Columns)))
		return false
	} else if it.incrementalColI > len(it.Row) {
		// column index exceeds row
		it.Context.CaptureErr(g.Error("unable to get it.incrementalCol: %d (len(it.Row) = %d)", it.incrementalColI, len(it.Row)))
		return false
	}

	incrementalCol := it.ds.Columns[it.incrementalColI]
	rowVal := it.Row[it.incrementalColI]

	if rowVal == nil {
		return true // consider as not above IncrementalVal
	}

again:
	switch iVal := it.incrementalVal.(type) {
	case string:
		switch {
		case incrementalCol.Type == "":
			it.incrementalVal = it.ds.Sp.ParseString(cast.ToString(it.incrementalVal))
			if _, ok := it.incrementalVal.(string); !ok {
				goto again // try other switch cases if not string
			}
		case incrementalCol.IsDatetime():
			incrementalValT, err := it.ds.Sp.ParseTime(iVal)
			if err != nil {
				it.Context.CaptureErr(g.Error(err, "unable to cast incremental value to time.Time: %s", iVal))
				it.incrementalVal = nil
				return false
			}
			it.incrementalVal = incrementalValT
			goto again
		case incrementalCol.IsInteger():
			incrementalValI, err := cast.ToInt64E(iVal)
			if err != nil {
				it.Context.CaptureErr(g.Error(err, "unable to cast incremental value to Int64: %s", iVal))
				it.incrementalVal = nil
				return false
			}
			it.incrementalVal = incrementalValI
		case incrementalCol.IsNumber():
			incrementalValF, err := cast.ToFloat64E(iVal)
			if err != nil {
				it.Context.CaptureErr(g.Error(err, "unable to cast incremental value to Float64: %s", iVal))
				it.incrementalVal = nil
				return false
			}
			it.incrementalVal = incrementalValF
		}
		return cast.ToString(iVal) >= cast.ToString(rowVal)
	case time.Time:
		rowValT, err := it.ds.Sp.ParseTime(rowVal)
		if err != nil {
			it.Context.CaptureErr(g.Error(err, "unable to cast row value to time.Time: %#v", rowVal))
			it.incrementalVal = nil
			return false
		}
		return iVal.UnixNano() >= rowValT.UnixNano()
	case int64:
		rowValI, err := cast.ToInt64E(rowVal)
		if err != nil {
			it.Context.CaptureErr(g.Error(err, "unable to cast row value to Int64: %#v", rowVal))
			it.incrementalVal = nil
			return false
		}
		return iVal >= rowValI
	case float64:
		rowValF, err := cast.ToFloat64E(rowVal)
		if err != nil {
			it.Context.CaptureErr(g.Error(err, "unable to cast row value to Float64: %#v", rowVal))
			it.incrementalVal = nil
			return false
		}
		return iVal >= rowValF
	default:
		return cast.ToString(iVal) >= cast.ToString(rowVal)
	}

	return false
}

func (it *Iterator) incrementStreamRowNum() {
	if it.dsBufferI == -1 {
		return
	}
	if it.prevStreamURL == it.ds.Metadata.StreamURL.Value {
		it.StreamRowNum++
	} else {
		it.prevStreamURL = it.ds.Metadata.StreamURL.Value
		it.StreamRowNum = 1
	}
}

func (it *Iterator) next() bool {
	it.RowIsCasted = false // reset RowIsCasted

	select {
	case <-it.Context.Ctx.Done():
		return false
	case it.Row = <-it.Reprocess:
		// g.DebugLow("Reprocess %s > %d", it.ds.ID, it.Counter)
		it.RowIsCasted = true // skip re-casting of single row
		return true
	default:
		if it.Closed {
			return false
		}

		// process ds Buffer, dsBufferI should be > -1
		if it.dsBufferI > -1 && it.dsBufferI < len(it.ds.Buffer) {
			it.Row = it.ds.Buffer[it.dsBufferI]
			if it.dsBufferI < len(it.dsBufferStream) && it.dsBufferStream[it.dsBufferI] != "" {
				it.ds.Metadata.StreamURL.Value = it.dsBufferStream[it.dsBufferI]
			}
			it.incrementStreamRowNum()
			it.dsBufferI++
			return true
		}

	processNext:
		next := it.nextFunc(it)
		if next {
			if it.BelowEqualIncrementalVal() {
				goto processNext
			}

			it.incrementStreamRowNum()
			it.Counter++

			// logic to improve perf but not checking if
			// df limit is reached each cycle
			if df := it.ds.Df(); df != nil && df.Limit > 0 {
				it.limitCnt++

				if it.Counter > df.Limit {
					return false
				} else if it.limitCnt >= 30 {
					// to check for limit reached each 30 rows
					it.limitCnt = 0
					if df.Count() > df.Limit {
						return false
					}
				}
			}
		}
		return next
	}
}

// WaitClosed waits until dataflow is closed
// hack to make sure all streams are pushed
func (ds *Datastream) WaitClosed() {
	for {
		if ds.IsClosed() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}
