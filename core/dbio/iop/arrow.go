package iop

import (
	"context"
	"io"
	"math"
	"math/big"
	"math/bits"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/float16"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/flarco/g"
	"github.com/samber/lo"
	"github.com/shopspring/decimal"
	"github.com/slingdata-io/sling-cli/core/env"
	"github.com/spf13/cast"
)

// ArrowReader is a arrow reader object using arrow v18
type ArrowReader struct {
	Path          string
	IpcReader     *ipc.Reader
	IpcFileReader *ipc.FileReader
	Data          *Dataset
	Context       *g.Context
	Memory        memory.Allocator

	selectedColIndices []int
	colMap             map[string]int
	nextRows           chan nextRows
	pending            [][]any // consumer side: rows of the current chunk
	chunk              [][]any // reader loop side: rows not sent yet
	schema             *arrow.Schema
	columns            Columns
	causer             streamCauser // nil when the source cannot explain a broken stream
}

// streamCauser is a stream source that can explain why its stream stopped.
// A nil err is a clean end of the arrow stream.
type streamCauser interface {
	Cause(err error) error
}

// cause adds the reason of the source to a stream error, or checks a clean end.
func (a *ArrowReader) cause(err error) error {
	if a.causer == nil {
		return err
	}
	return a.causer.Cause(err)
}

// nextRows is a chunk of rows, or an error that follows the rows sent before it.
type nextRows struct {
	rows [][]any
	err  error
}

// sendErr gives err to the consumer, unless it stopped reading.
// The rows read before the error go first.
func (a *ArrowReader) sendErr(err error) {
	a.flushChunk()
	select {
	case a.nextRows <- nextRows{err: err}:
	case <-a.Context.Ctx.Done():
	}
}

func NewArrowFileReader(reader *os.File, selected []string) (a *ArrowReader, err error) {
	ctx := g.NewContext(context.Background())

	// a nil reader with no error would panic in the caller
	defer func() {
		if r := recover(); r != nil {
			a, err = nil, g.Error("panic occurred! %#v\n%s", r, string(debug.Stack()))
		}
	}()

	mem := memory.NewGoAllocator()

	// Create arrow file reader
	ipcFileReader, err := ipc.NewFileReader(reader, ipc.WithAllocator(mem))
	if err != nil {
		return a, g.Error(err, "could not create arrow reader")
	}

	a = &ArrowReader{
		IpcFileReader: ipcFileReader,
		nextRows:      make(chan nextRows, 10),
		Context:       ctx,
		Memory:        mem,
	}

	// Get schema
	a.schema = ipcFileReader.Schema()

	// Convert arrow schema to columns
	a.columns = ArrowSchemaToColumns(a.schema)
	a.colMap = a.columns.FieldMap(true)

	a.selectedColIndices = lo.Map(a.columns, func(c Column, i int) int { return i })

	if len(selected) > 0 {
		colMap := a.columns.FieldMap(true)
		a.selectedColIndices = []int{}
		for _, colName := range selected {
			if index, found := colMap[strings.ToLower(colName)]; found {
				a.selectedColIndices = append(a.selectedColIndices, index)
			} else {
				return a, g.Error("selected column '%s' not found", colName)
			}
		}
	}

	go a.readFileRowsLoop()

	return
}

func NewArrowReader(reader io.Reader, selected []string) (a *ArrowReader, err error) {
	ctx := g.NewContext(context.Background())

	// a nil reader with no error would panic in the caller
	defer func() {
		if r := recover(); r != nil {
			a, err = nil, g.Error("panic occurred! %#v\n%s", r, string(debug.Stack()))
		}
	}()

	mem := memory.NewGoAllocator()

	a = &ArrowReader{
		nextRows: make(chan nextRows, 10),
		Context:  ctx,
		Memory:   mem,
	}
	a.causer, _ = reader.(streamCauser)

	// Create arrow reader
	a.IpcReader, err = ipc.NewReader(reader, ipc.WithAllocator(mem))
	if err != nil {
		return nil, g.Error(a.cause(err), "could not create arrow reader")
	}

	// Get schema
	a.schema = a.IpcReader.Schema()

	// Convert arrow schema to columns
	a.columns = ArrowSchemaToColumns(a.schema)
	a.colMap = a.columns.FieldMap(true)

	a.selectedColIndices = lo.Map(a.columns, func(c Column, i int) int { return i })

	if len(selected) > 0 {
		colMap := a.columns.FieldMap(true)
		a.selectedColIndices = []int{}
		for _, colName := range selected {
			if index, found := colMap[strings.ToLower(colName)]; found {
				a.selectedColIndices = append(a.selectedColIndices, index)
			} else {
				return a, g.Error("selected column '%s' not found", colName)
			}
		}
	}

	go a.readRowsLoop()

	return
}

func (a *ArrowReader) Columns() Columns {
	if len(a.selectedColIndices) > 0 {
		newCols := make(Columns, len(a.selectedColIndices))
		for i, ci := range a.selectedColIndices {
			newCols[i] = a.columns[ci]
		}
		return newCols
	}
	return a.columns
}

// ArrowSchemaToColumns converts arrow schema to Columns
func ArrowSchemaToColumns(schema *arrow.Schema) Columns {
	cols := make(Columns, len(schema.Fields()))

	for i, field := range schema.Fields() {
		col := Column{
			Name:     field.Name,
			Position: i + 1,
			Metadata: map[string]string{},
		}

		// Map arrow types to column types
		switch field.Type.ID() {
		case arrow.BOOL:
			col.Type = BoolType
			col.DbType = "BOOL"
		case arrow.INT8, arrow.INT16:
			col.Type = SmallIntType
			col.DbType = field.Type.String()
		case arrow.INT32:
			col.Type = IntegerType
			col.DbType = field.Type.String()
		case arrow.INT64:
			col.Type = BigIntType
			col.DbType = "INT64"
		case arrow.UINT8, arrow.UINT16:
			col.Type = IntegerType
			col.DbType = field.Type.String()
		case arrow.UINT32:
			col.Type = BigIntType
			col.DbType = field.Type.String()
		case arrow.UINT64:
			col.Type = DecimalType // values above the int64 maximum
			col.DbType = "UINT64"
			col.DbPrecision = 20
		case arrow.FLOAT32, arrow.FLOAT64:
			col.Type = FloatType
			col.DbType = field.Type.String()
		case arrow.DECIMAL32, arrow.DECIMAL64, arrow.DECIMAL128, arrow.DECIMAL256:
			col.Type = DecimalType
			if dt, ok := field.Type.(arrow.DecimalType); ok {
				col.DbPrecision = int(dt.GetPrecision())
				col.DbScale = int(dt.GetScale())
			}
			col.DbType = "DECIMAL"
		case arrow.DATE32, arrow.DATE64:
			col.Type = DateType
			col.DbType = "DATE"
		case arrow.TIME32, arrow.TIME64:
			// ColumnsToArrowSchema maps TimeType back to time64[us], so a
			// TIME column round-trips. Without this it arrived as utf8, which
			// the lane cannot cast from time64[us] (D3).
			col.Type = TimeType
			col.DbType = "TIME"
		case arrow.TIMESTAMP:
			col.Type = DatetimeType
			col.DbType = "TIMESTAMP"
			if tsType, ok := field.Type.(*arrow.TimestampType); ok {
				col.Metadata["timeUnit"] = tsType.Unit.String()
				if tsType.TimeZone != "" {
					col.Metadata["timeZone"] = tsType.TimeZone
					col.Type = TimestampzType
					col.DbType = "TIMESTAMPTZ"
				}
				// The declared type wins when present. A datetime may carry a
				// zone purely to label its values, and that must not turn it
				// into a timestampz in the target DDL.
				if declared, ok := field.Metadata.GetValue(arrowDeclaredTypeKey); ok {
					switch ColumnType(declared) {
					case DatetimeType:
						col.Type = DatetimeType
						col.DbType = "TIMESTAMP"
					case TimestampType:
						col.Type = TimestampType
						col.DbType = "TIMESTAMP"
					case TimestampzType:
						col.Type = TimestampzType
						col.DbType = "TIMESTAMPTZ"
					}
				}
			}
		case arrow.STRING, arrow.LARGE_STRING:
			col.Type = StringType
			col.DbType = "STRING"
		case arrow.BINARY, arrow.LARGE_BINARY:
			col.Type = BinaryType
			col.DbType = "BINARY"
		default:
			col.Type = StringType
			col.DbType = field.Type.String()
		}

		col.Sourced = true
		cols[i] = col
	}

	return cols
}

func (a *ArrowReader) readRowsLoop() {
	// a corrupt batch can panic in the value reads; the consumer must get it
	defer func() {
		if r := recover(); r != nil {
			a.sendErr(a.cause(g.Error("panic occurred while reading arrow rows! %v\n%s", r, string(debug.Stack()))))
		}
		close(a.nextRows)
	}()

	// Read all records
	for a.IpcReader.Next() {
		record := a.IpcReader.Record()
		ok := a.sendRecordRows(record)
		record.Release()
		if !ok {
			return // the consumer stopped reading
		}
	}

	// a truncated or failed stream ends Next() like a clean one
	if err := a.cause(a.IpcReader.Err()); err != nil {
		a.sendErr(err)
	}
}

func (a *ArrowReader) readFileRowsLoop() {
	defer func() {
		if r := recover(); r != nil {
			a.sendErr(g.Error("panic occurred while reading arrow rows! %v\n%s", r, string(debug.Stack())))
		}
		close(a.nextRows)
	}()

	// Read all records
	for i := 0; i < a.IpcFileReader.NumRecords(); i++ {
		record, err := a.IpcFileReader.ReadAt(int64(i))
		if err != nil {
			a.sendErr(g.Error(err, "could not read record"))
			return
		}
		ok := a.sendRecordRows(record)
		record.Release()
		if !ok {
			return // the consumer stopped reading
		}
	}
}

// sendRecordRows sends the rows of the record in chunks of at most RowChunkSize.
// It returns false when the consumer stopped reading.
func (a *ArrowReader) sendRecordRows(record arrow.RecordBatch) bool {
	numRows := int(record.NumRows())
	numCols := int(record.NumCols())

	// Create selected columns slice
	selectedCols := make([]arrow.Array, len(a.selectedColIndices))
	for j, idx := range a.selectedColIndices {
		if idx < numCols {
			selectedCols[j] = record.Column(idx)
		}
	}

	for rowIdx := 0; rowIdx < numRows; rowIdx++ {
		row := make([]any, len(a.selectedColIndices))

		for j, arr := range selectedCols {
			if arr != nil && arr.Len() > rowIdx {
				row[j] = GetValueFromArrowArray(arr, rowIdx)
			}
		}

		a.chunk = append(a.chunk, row)
		if len(a.chunk) >= RowChunkSize && !a.flushChunk() {
			return false
		}
	}

	return a.flushChunk()
}

// flushChunk sends the rows that are not sent yet. It returns false when the
// consumer stopped reading.
func (a *ArrowReader) flushChunk() bool {
	if len(a.chunk) == 0 {
		return true
	}
	select {
	case a.nextRows <- nextRows{rows: a.chunk}:
		a.chunk = make([][]any, 0, RowChunkSize)
		return true
	case <-a.Context.Ctx.Done():
		return false
	}
}

// nextFunc serves the rows of the current chunk, then blocks on the chunk
// channel: the reader loop closes it when the last row is sent, and the
// context closes the wait on a cancel. The old polling loop both slept 10 ms
// per row and read `done` from the other goroutine.
func (a *ArrowReader) nextFunc(it *Iterator) bool {
	for len(a.pending) == 0 {
		select {
		case next, ok := <-a.nextRows:
			if !ok {
				// channel is closed, no more rows
				return false
			}
			if err := next.err; err != nil {
				it.Context.CaptureErr(g.Error(err, "could not read Arrow row"))
				return false
			}
			a.pending = next.rows
		case <-it.Context.Ctx.Done():
			return false
		}
	}

	it.Row, a.pending[0] = a.pending[0], nil
	a.pending = a.pending[1:]
	return true
}

// arrowRecordWriter is the subset of *ipc.FileWriter / *ipc.Writer we use,
// so ArrowWriter can hold either format behind one field.
type arrowRecordWriter interface {
	Write(arrow.RecordBatch) error
	Close() error
}

// ArrowWriter is an arrow writer object using arrow v18
type ArrowWriter struct {
	Writer       arrowRecordWriter
	columns      Columns
	arrowSchema  *arrow.Schema
	mem          memory.Allocator
	builders     []array.Builder
	rowsBuffered int
	decimals     decimalLimits
	integers     integerLimits

	// record path (WriteRecord): the record buffers go straight to the writer
	recordsWritten int64
}

// NewArrowWriter creates a new Arrow IPC file writer. Extra options (e.g.
// ipc.WithZstd(), ipc.WithLZ4(), ipc.WithCompressConcurrency(n)) are appended
// after the default schema and allocator options and forwarded to
// ipc.NewFileWriter.
func NewArrowWriter(w io.Writer, columns Columns, opts ...ipc.Option) (a *ArrowWriter, err error) {

	// on a copy: the caller's columns give the target DDL
	columns = columns.FileDecimals()

	a = &ArrowWriter{
		columns: columns,
		mem:     memory.NewGoAllocator(),
	}

	// Create arrow schema from columns
	a.arrowSchema = ColumnsToArrowSchema(columns)
	a.decimals = newDecimalLimits(a.arrowSchema)
	a.integers = newIntegerLimits(a.arrowSchema)

	// Create arrow file writer
	writerOpts := append([]ipc.Option{ipc.WithSchema(a.arrowSchema), ipc.WithAllocator(a.mem)}, opts...)
	writer, err := ipc.NewFileWriter(w, writerOpts...)
	if err != nil {
		return nil, g.Error(err, "could not create arrow writer")
	}
	a.Writer = writer

	// Initialize builders
	a.builders = make([]array.Builder, len(columns))
	for i, field := range a.arrowSchema.Fields() {
		a.builders[i] = a.createBuilder(field.Type)
	}

	return a, nil
}

// NewArrowStreamWriter creates an Arrow IPC stream writer (vs. the file format
// produced by NewArrowWriter). Use this when the destination is not seekable
// — e.g. stdout, a network socket, or a pipe. Stream consumers read it with
// pyarrow.ipc.open_stream / arrow::ipc::RecordBatchStreamReader.
func NewArrowStreamWriter(w io.Writer, columns Columns, opts ...ipc.Option) (a *ArrowWriter, err error) {

	columns = columns.FileDecimals()

	a = &ArrowWriter{
		columns: columns,
		mem:     memory.NewGoAllocator(),
	}

	a.arrowSchema = ColumnsToArrowSchema(columns)
	a.decimals = newDecimalLimits(a.arrowSchema)
	a.integers = newIntegerLimits(a.arrowSchema)

	writerOpts := append([]ipc.Option{ipc.WithSchema(a.arrowSchema), ipc.WithAllocator(a.mem)}, opts...)
	a.Writer = ipc.NewWriter(w, writerOpts...)

	a.builders = make([]array.Builder, len(columns))
	for i, field := range a.arrowSchema.Fields() {
		a.builders[i] = a.createBuilder(field.Type)
	}

	return a, nil
}

func (a *ArrowWriter) createBuilder(dtype arrow.DataType) array.Builder {
	switch dtype.ID() {
	case arrow.BOOL:
		return array.NewBooleanBuilder(a.mem)
	case arrow.INT16:
		return array.NewInt16Builder(a.mem)
	case arrow.INT32:
		return array.NewInt32Builder(a.mem)
	case arrow.INT64:
		return array.NewInt64Builder(a.mem)
	case arrow.FLOAT64:
		return array.NewFloat64Builder(a.mem)
	case arrow.DECIMAL128:
		return array.NewDecimal128Builder(a.mem, dtype.(*arrow.Decimal128Type))
	case arrow.DECIMAL256:
		return array.NewDecimal256Builder(a.mem, dtype.(*arrow.Decimal256Type))
	case arrow.DATE32:
		return array.NewDate32Builder(a.mem)
	case arrow.TIMESTAMP:
		return array.NewTimestampBuilder(a.mem, dtype.(*arrow.TimestampType))
	case arrow.TIME64:
		return array.NewTime64Builder(a.mem, dtype.(*arrow.Time64Type))
	case arrow.STRING:
		return array.NewStringBuilder(a.mem)
	case arrow.BINARY:
		return array.NewBinaryBuilder(a.mem, dtype.(*arrow.BinaryType))
	case arrow.EXTENSION:
		return array.NewBuilder(a.mem, dtype)
	default:
		return array.NewStringBuilder(a.mem)
	}
}

func (a *ArrowWriter) WriteRow(row []any) error {
	if err := a.decimals.Check(row); err != nil {
		return err
	}
	if err := a.integers.Check(row); err != nil {
		return err
	}
	for i, val := range row {
		if i >= len(a.builders) {
			continue
		}

		builder := a.builders[i]

		if val == nil {
			builder.AppendNull()
			continue
		}

		AppendToBuilder(builder, &a.columns[i], val)
	}

	a.rowsBuffered++

	// Write batch every 10000 rows
	if a.rowsBuffered >= 10000 {
		return a.flushBatch()
	}

	return nil
}

// decimalLimit is the Arrow decimal type of a column.
type decimalLimit struct {
	index     int
	name      string
	precision int32
	scale     int32
}

// decimalLimits rejects a decimal value with more integer digits than its
// Arrow type holds. Such a value makes a file that is not valid, or a wrong
// value in Parquet.
type decimalLimits []decimalLimit

func newDecimalLimits(schema *arrow.Schema) (dl decimalLimits) {
	for i, f := range schema.Fields() {
		switch t := f.Type.(type) {
		case *arrow.Decimal128Type:
			dl = append(dl, decimalLimit{i, f.Name, t.Precision, t.Scale})
		case *arrow.Decimal256Type:
			dl = append(dl, decimalLimit{i, f.Name, t.Precision, t.Scale})
		}
	}
	return dl
}

func (dl decimalLimits) Check(row []any) error {
	for _, l := range dl {
		if l.index >= len(row) || row[l.index] == nil {
			continue
		}
		val := cast.ToString(row[l.index])
		if n := decimalIntDigits(val); n > int(l.precision-l.scale) {
			return g.Error("value %s of column %s does not fit decimal(%d,%d). Set a wider type for the column, for example with `columns: {%s: string}`", val, l.name, l.precision, l.scale, l.name)
		}
	}
	return nil
}

// integerLimit is the Arrow integer type of a column.
type integerLimit struct {
	index int
	name  string
	dtype arrow.DataType
}

// integerLimits rejects a value that an Arrow integer column does not hold.
// Without it, AppendToBuilder writes 0 for text and cuts fractions.
type integerLimits []integerLimit

func newIntegerLimits(schema *arrow.Schema) (il integerLimits) {
	for i, f := range schema.Fields() {
		switch f.Type.ID() {
		case arrow.INT16, arrow.INT32, arrow.INT64:
			il = append(il, integerLimit{i, f.Name, f.Type})
		}
	}
	return il
}

func (il integerLimits) Check(row []any) error {
	for _, l := range il {
		if l.index >= len(row) || row[l.index] == nil || l.fits(row[l.index]) {
			continue
		}
		val := row[l.index]
		hint := "string"
		if f, err := cast.ToFloat64E(val); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			fitsInt64 := f == math.Trunc(f) && f >= -(1<<63) && f < 1<<63
			hint = lo.Ternary(fitsInt64 && l.dtype.ID() != arrow.INT64, "bigint", "decimal")
		}
		return g.Error("value %v of column %s does not fit %s. Set a wider type for the column, for example with `columns: {%s: %s}`", val, l.name, l.dtype, l.name, hint)
	}
	return nil
}

// fits tells if AppendToBuilder writes val with no loss. It must accept the
// same values as the cast in AppendToBuilder.
func (l integerLimit) fits(val any) bool {
	var n int64
	switch v := val.(type) {
	case int64:
		n = v
	case int32:
		n = int64(v)
	case int16:
		n = int64(v)
	case int:
		n = int64(v)
	case float32:
		return l.fits(float64(v))
	case float64:
		if v != math.Trunc(v) || v < -(1<<63) || v >= 1<<63 {
			return false
		}
		n = int64(v)
	case uint:
		if uint64(v) > math.MaxInt64 {
			return false
		}
		n = int64(v)
	case uint64:
		if v > math.MaxInt64 {
			return false
		}
		n = int64(v)
	default:
		var err error
		if n, err = cast.ToInt64E(val); err != nil {
			return false
		}
	}

	switch l.dtype.ID() {
	case arrow.INT16:
		return n >= math.MinInt16 && n <= math.MaxInt16
	case arrow.INT32:
		return n >= math.MinInt32 && n <= math.MaxInt32
	}
	return true
}

// DecimalFit finds the decimal type that holds a set of values with no loss.
// A column with no precision (Postgres numeric) takes any value, so its
// values give the Arrow type.
type DecimalFit struct {
	intDigits int32
	scale     int32
}

// Add counts the digits of a value. A value that is not a number has no effect.
func (f *DecimalFit) Add(val any) {
	if val == nil {
		return
	}
	s := strings.ReplaceAll(strings.ReplaceAll(cast.ToString(val), ",", ""), "$", "")
	d, err := decimal.NewFromString(strings.TrimSpace(s))
	if err != nil {
		return
	}
	exp := d.Exponent()
	digits := int32(len(new(big.Int).Abs(d.Coefficient()).String()))
	f.intDigits = max(f.intDigits, digits+exp)
	f.scale = max(f.scale, -exp)
}

// ArrowType gives decimal128 when the values fit in it, else decimal256.
func (f DecimalFit) ArrowType() (arrow.DataType, error) {
	switch need := f.intDigits + f.scale; {
	case need <= decimal128.MaxPrecision:
		return &arrow.Decimal128Type{Precision: decimal128.MaxPrecision, Scale: f.scale}, nil
	case need <= decimal256.MaxPrecision:
		return &arrow.Decimal256Type{Precision: decimal256.MaxPrecision, Scale: f.scale}, nil
	}
	return nil, g.Error("a value has %d integer digits and %d fraction digits, more than decimal(%d) holds", f.intDigits, f.scale, decimal256.MaxPrecision)
}

// decimalIntDigits gives the count of integer digits of a decimal text,
// without leading zeros.
func decimalIntDigits(val string) (n int) {
	if strings.ContainsAny(val, "eE") {
		f, ok := new(big.Float).SetString(strings.TrimSpace(val))
		if !ok || f.IsInf() {
			return 0
		}
		i, _ := f.Int(nil)
		val = i.String()
	}
	for _, c := range val {
		switch {
		case c == '.':
			return n
		case c == '0' && n == 0:
		case c >= '0' && c <= '9':
			n++
		}
	}
	return n
}

func (a *ArrowWriter) flushBatch() error {
	if a.rowsBuffered == 0 {
		return nil
	}

	// Build arrays
	arrays := make([]arrow.Array, len(a.builders))
	for i, builder := range a.builders {
		arrays[i] = builder.NewArray()
		defer arrays[i].Release()
	}

	// Create record batch
	batch := array.NewRecordBatch(a.arrowSchema, arrays, int64(a.rowsBuffered))
	defer batch.Release()

	// Write the batch
	err := a.Writer.Write(batch)
	if err != nil {
		return g.Error(err, "could not write batch")
	}

	// Reset builders
	for i := range a.builders {
		a.builders[i].Release()
		a.builders[i] = a.createBuilder(a.arrowSchema.Field(i).Type)
	}

	a.rowsBuffered = 0
	return nil
}

func (a *ArrowWriter) Close() error {
	// Flush any remaining rows
	err := a.flushBatch()
	if err != nil {
		return err
	}

	// Release builders
	for _, builder := range a.builders {
		builder.Release()
	}

	// Close the writer
	return a.Writer.Close()
}

func (a *ArrowWriter) Columns() Columns {
	return a.columns
}

// unwrapSchemaExtensions returns schema with every extension field replaced by
// its storage type. The stream schema of an ADBC reader carries the driver's
// arrow.opaque fields, but the records it produces carry plain storage arrays,
// so a file written from the stream schema alone would not read back.
func unwrapSchemaExtensions(schema *arrow.Schema) *arrow.Schema {
	if schema == nil {
		return nil
	}
	changed := false
	fields := make([]arrow.Field, schema.NumFields())
	for i, f := range schema.Fields() {
		if ext, ok := f.Type.(arrow.ExtensionType); ok {
			f.Type = ext.StorageType()
			changed = true
		}
		// the ARROW extension keys rebuild the extension type on read, so
		// they must go with it, or a Parquet reader re-applies the driver's
		// opaque type to a column whose storage does not match it
		if md := f.Metadata; hasMetadataKey(md, arrowExtensionNameKey) || hasMetadataKey(md, arrowExtensionMetadataKey) {
			keys := []string{}
			values := []string{}
			for j, k := range md.Keys() {
				if k == arrowExtensionNameKey || k == arrowExtensionMetadataKey {
					continue
				}
				keys = append(keys, k)
				values = append(values, md.Values()[j])
			}
			f.Metadata = arrow.NewMetadata(keys, values)
			changed = true
		}
		fields[i] = f
	}
	if !changed {
		return schema
	}
	meta := schema.Metadata()
	return arrow.NewSchema(fields, &meta)
}

// hasMetadataKey reports whether metadata carries key.
func hasMetadataKey(md arrow.Metadata, key string) bool {
	for _, k := range md.Keys() {
		if k == key {
			return true
		}
	}
	return false
}

const (
	arrowExtensionNameKey     = "ARROW:extension:name"
	arrowExtensionMetadataKey = "ARROW:extension:metadata"
)

// unwrapRecordExtensions rebinds a record to schema, replacing every
// extension array with its storage array. A parquet file written straight
// from an ADBC reader otherwise carries arrow.opaque for its numeric columns,
// and a reader that applies the file's arrow schema then sees a storage type
// the file's physical column does not match.
func unwrapRecordExtensions(rec arrow.RecordBatch, schema *arrow.Schema) (arrow.RecordBatch, error) {
	if rec.Schema().Equal(schema) {
		return rec, nil
	}
	if !arrowSchemaFieldsMatch(rec.Schema(), schema) && !arrowSchemaStoragesMatch(rec.Schema(), schema) {
		return nil, g.Error("record schema %s does not match %s", rec.Schema(), schema)
	}
	cols := make([]arrow.Array, rec.NumCols())
	for i := range cols {
		arr := rec.Column(i)
		if extArr, ok := arr.(array.ExtensionArray); ok {
			cols[i] = extArr.Storage()
			continue
		}
		cols[i] = arr
	}
	return array.NewRecordBatch(schema, cols, rec.NumRows()), nil
}

// arrowSchemaStoragesMatch reports whether every field of a has the same name
// and type as b once extensions are replaced by their storage types.
func arrowSchemaStoragesMatch(a, b *arrow.Schema) bool {
	if a == nil || b == nil || a.NumFields() != b.NumFields() {
		return false
	}
	for i := 0; i < a.NumFields(); i++ {
		af, bf := a.Field(i), b.Field(i)
		at := af.Type
		if ext, ok := at.(arrow.ExtensionType); ok {
			at = ext.StorageType()
		}
		if af.Name != bf.Name || !arrow.TypeEqual(at, bf.Type) {
			return false
		}
	}
	return true
}

// arrowSchemaFieldsMatch reports whether two schemas carry the same fields in
// the same order with the same names and types, ignoring field metadata.
func arrowSchemaFieldsMatch(a, b *arrow.Schema) bool {
	if a == nil || b == nil || a.NumFields() != b.NumFields() {
		return false
	}
	for i := 0; i < a.NumFields(); i++ {
		af, bf := a.Field(i), b.Field(i)
		if af.Name != bf.Name || !arrow.TypeEqual(af.Type, bf.Type) {
			return false
		}
	}
	return true
}

// WriteRecord writes one record to the Arrow IPC file, for the arrow lane.
// The record must carry the writer's schema. A record whose fields match by
// name and type is rebound to the writer's schema first: a reader's field
// metadata (driver type hints) is not part of the schema this writer stores.
func (a *ArrowWriter) WriteRecord(rec arrow.RecordBatch) error {
	if rec == nil || rec.NumRows() == 0 {
		return nil
	}
	if !rec.Schema().Equal(a.arrowSchema) {
		if !arrowSchemaFieldsMatch(rec.Schema(), a.arrowSchema) {
			return g.Error("record schema %s does not match the writer schema %s", rec.Schema(), a.arrowSchema)
		}
		bound := array.NewRecordBatch(a.arrowSchema, rec.Columns(), rec.NumRows())
		defer bound.Release()
		rec = bound
	}
	if err := a.Writer.Write(rec); err != nil {
		return g.Error(err, "could not write record")
	}
	a.recordsWritten++
	return nil
}

func ColumnsToArrowSchema(columns Columns) *arrow.Schema {
	fields := make([]arrow.Field, len(columns))

	for i, col := range columns {
		var arrowType arrow.DataType

		switch col.Type {
		case BoolType:
			arrowType = arrow.FixedWidthTypes.Boolean
		case IntegerType:
			arrowType = arrow.PrimitiveTypes.Int32
		case SmallIntType:
			// a smallint source keeps its width so an ADBC ingest matches the
			// SMALLINT DDL, and the parquet/arrow file type stays int16
			arrowType = arrow.PrimitiveTypes.Int16
		case BigIntType:
			arrowType = arrow.PrimitiveTypes.Int64
		case FloatType:
			arrowType = arrow.PrimitiveTypes.Float64
		case DecimalType:
			// a scale of 0 is real only when the precision is set
			precision, scale := col.DbPrecision, col.DbScale
			if precision == 0 {
				precision = env.DdlMinDecLength
				if scale == 0 {
					scale = env.DdlMinDecScale
				}
			}
			if precision > 38 {
				arrowType = &arrow.Decimal256Type{Precision: int32(precision), Scale: int32(scale)}
			} else {
				arrowType = &arrow.Decimal128Type{Precision: int32(precision), Scale: int32(scale)}
			}
		case DateType:
			arrowType = arrow.FixedWidthTypes.Date32
		case DatetimeType, TimestampType, TimestampzType:
			unit := arrow.Microsecond // iceberg does not support nano, micro as default
			switch col.Metadata["timeUnit"] {
			case "s":
				unit = arrow.Second
			case "ms":
				unit = arrow.Millisecond
			case "us":
				unit = arrow.Microsecond
			case "ns":
				unit = arrow.Nanosecond
			}
			// Carry the column's zone in the schema so the read path can
			// restore the original offset. The FixedWidthTypes.Timestamp_*
			// globals are all hardcoded to "UTC", so building the type here is
			// what lets a non-UTC connection `loc` survive the round trip.
			arrowType = &arrow.TimestampType{Unit: unit, TimeZone: arrowSchemaTimeZone(col)}
		case TimeType, TimezType:
			// Iceberg Time (microsecond precision), matching iopTypeToIcebergPrimitiveType
			arrowType = arrow.FixedWidthTypes.Time64us
		case UUIDType:
			// Iceberg UUID via the arrow.uuid extension, matching iopTypeToIcebergPrimitiveType
			arrowType = extensions.NewUUIDType()
		case StringType, TextType, JsonType:
			arrowType = arrow.BinaryTypes.String
		case BinaryType:
			arrowType = arrow.BinaryTypes.Binary
		default:
			arrowType = arrow.BinaryTypes.String
		}

		fields[i] = arrow.Field{
			Name:     col.Name,
			Type:     arrowType,
			Nullable: true,
		}

		// Record the declared type for timestamps. Arrow's TimeZone is the only
		// zone signal it has, so a zone-carrying datetime is otherwise
		// indistinguishable from a timestampz on the way back. Keeping the
		// declared type here lets the zone act purely as a label.
		if col.Type == DatetimeType || col.Type == TimestampType || col.Type == TimestampzType {
			fields[i].Metadata = arrow.NewMetadata(
				[]string{arrowDeclaredTypeKey}, []string{string(col.Type)})
		}
	}

	return arrow.NewSchema(fields, nil)
}

// parseTimeOfDayE parses a value into time.Time, also handling bare time-of-day
// strings (e.g. "08:30:00") that cast.ToTimeE rejects for lacking a date
func parseTimeOfDayE(val interface{}) (time.Time, error) {
	if t, err := cast.ToTimeE(val); err == nil {
		return t, nil
	}
	s := strings.TrimSpace(cast.ToString(val))
	for _, layout := range []string{
		"15:04:05.999999999",
		"15:04:05.999999",
		"15:04:05.999",
		"15:04:05",
		"15:04:05.999999999Z07:00",
		"15:04:05.999999Z07:00",
		"15:04:05Z07:00",
		"15:04:05-07",
		"15:04",
	} {
		if t, err := time.Parse(layout, s); err == nil {
			return t, nil
		}
	}
	return time.Time{}, g.Error("could not parse time-of-day value: %v", val)
}

func AppendToBuilder(builder array.Builder, col *Column, val interface{}) {

	if val == nil {
		builder.AppendNull()
		return
	}

	switch b := builder.(type) {
	case *array.BinaryBuilder:
		b.Append([]byte(cast.ToString(val)))
	case *array.BinaryDictionaryBuilder:
		b.Append([]byte(cast.ToString(val)))
	case *array.BinaryViewBuilder:
		b.Append([]byte(cast.ToString(val)))
	case *extensions.Bool8Builder:
		b.Append(cast.ToBool(val))
	case *array.BooleanBuilder:
		b.Append(cast.ToBool(val))
	case *array.Date32Builder:
		tVal, _ := cast.ToTimeE(val)
		days := int32(tVal.Unix() / 86400)
		b.Append(arrow.Date32(days))
	case *array.Date64Builder:
		tVal, _ := cast.ToTimeE(val)
		b.Append(arrow.Date64(tVal.UnixMilli()))
	case *array.DayTimeIntervalBuilder:
		// DayTimeInterval expects days and milliseconds
		tVal, _ := cast.ToTimeE(val)
		days := int32(tVal.Unix() / 86400)
		millis := int32((tVal.Unix() % 86400) * 1000)
		b.Append(arrow.DayTimeInterval{Days: days, Milliseconds: millis})
	case *array.Decimal128Builder:
		valStr := cast.ToString(val)
		if num, ok := parseDecimal128(valStr, b.Type().(*arrow.Decimal128Type).Scale); ok {
			b.Append(num)
			return
		}

		// Clean value (remove currency symbols, commas)
		cleanValue := strings.ReplaceAll(strings.ReplaceAll(valStr, ",", ""), "$", "")

		// Convert to decimal128 using big.Rat for exact arithmetic
		rat := new(big.Rat)
		if _, ok := rat.SetString(cleanValue); ok {
			// Get numerator and denominator
			num := rat.Num()
			denom := rat.Denom()

			// the builder type gives the scale
			scaleToUse := b.Type().(*arrow.Decimal128Type).Scale
			scale := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scaleToUse)), nil)

			// Calculate scaled value: num * scale / denom, truncated toward zero
			scaledNum := new(big.Int).Mul(num, scale)
			scaledVal := new(big.Int).Quo(scaledNum, denom)

			// Convert to Decimal128
			dec128 := decimal128.FromBigInt(scaledVal)
			b.Append(dec128)
		} else {
			b.AppendNull()
		}
	case *array.Decimal256Builder:
		valStr := cast.ToString(val)
		// Clean value (remove currency symbols, commas)
		cleanValue := strings.ReplaceAll(strings.ReplaceAll(valStr, ",", ""), "$", "")

		// Convert to decimal256 using big.Rat for exact arithmetic
		rat := new(big.Rat)
		if _, ok := rat.SetString(cleanValue); ok {
			// Get numerator and denominator
			num := rat.Num()
			denom := rat.Denom()

			// the builder type gives the scale
			scaleToUse := b.Type().(*arrow.Decimal256Type).Scale
			scale := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scaleToUse)), nil)

			// Calculate scaled value: num * scale / denom, truncated toward zero
			scaledNum := new(big.Int).Mul(num, scale)
			scaledVal := new(big.Int).Quo(scaledNum, denom)

			// Convert to Decimal256
			dec256 := decimal256.FromBigInt(scaledVal)
			b.Append(dec256)
		} else {
			b.AppendNull()
		}
	case *array.DenseUnionBuilder:
		// Dense unions require type code and child index
		// For now, append to the first child (string type)
		b.Append(0)
		child := b.Child(0).(*array.StringBuilder)
		child.Append(cast.ToString(val))
	case *array.DurationBuilder:
		// Duration in nanoseconds
		durVal := cast.ToDuration(val)
		b.Append(arrow.Duration(durVal.Nanoseconds()))
	case *array.ExtensionBuilder:
		// Extension types delegate to their storage type
		// This is a generic handler - specific extensions may need custom logic
		b.Builder.AppendValueFromString(cast.ToString(val))
	case *array.FixedSizeBinaryBuilder:
		bytes := []byte(cast.ToString(val))
		// Pad or truncate to match fixed size
		fixedSize := b.Type().(*arrow.FixedSizeBinaryType).ByteWidth
		if len(bytes) < fixedSize {
			// Pad with zeros
			padded := make([]byte, fixedSize)
			copy(padded, bytes)
			b.Append(padded)
		} else {
			// Truncate if too long
			b.Append(bytes[:fixedSize])
		}
	case *array.FixedSizeBinaryDictionaryBuilder:
		bytes := []byte(cast.ToString(val))
		// Pad or truncate to match fixed size
		fixedSize := b.Type().(*arrow.FixedSizeBinaryType).ByteWidth
		if len(bytes) < fixedSize {
			// Pad with zeros
			padded := make([]byte, fixedSize)
			copy(padded, bytes)
			b.Append(padded)
		} else {
			// Truncate if too long
			b.Append(bytes[:fixedSize])
		}
	case *array.FixedSizeListBuilder:
		// Fixed size lists require exactly n values
		// For simplicity, we'll append the same value n times
		b.Append(true)
		valueBuilder := b.ValueBuilder()
		listSize := b.Type().(*arrow.FixedSizeListType).Len()
		for i := 0; i < int(listSize); i++ {
			// Append the value to the value builder
			// This assumes a string value builder
			if sb, ok := valueBuilder.(*array.StringBuilder); ok {
				sb.Append(cast.ToString(val))
			} else {
				valueBuilder.AppendNull()
			}
		}
	case *array.Float16Builder:
		b.Append(float16.New(cast.ToFloat32(val)))
	case *array.Float32Builder:
		b.Append(cast.ToFloat32(val))
	case *array.Float64Builder:
		b.Append(cast.ToFloat64(val))
	case *array.Int16Builder:
		b.Append(cast.ToInt16(val))
	case *array.Int32Builder:
		b.Append(cast.ToInt32(val))
	case *array.Int64Builder:
		b.Append(cast.ToInt64(val))
	case *array.Int8Builder:
		b.Append(cast.ToInt8(val))
	case *array.LargeListBuilder:
		// Handle as single-element list
		b.Append(true)
		valueBuilder := b.ValueBuilder()
		if sb, ok := valueBuilder.(*array.StringBuilder); ok {
			sb.Append(cast.ToString(val))
		} else {
			valueBuilder.AppendNull()
		}
	case *array.LargeListViewBuilder:
		// Handle as single-element list view
		valueBuilder := b.ValueBuilder()
		if sb, ok := valueBuilder.(*array.StringBuilder); ok {
			sb.Append(cast.ToString(val))
		} else {
			valueBuilder.AppendNull()
		}
		b.Append(true)
	case *array.LargeStringBuilder:
		b.Append(cast.ToString(val))
	case *array.ListBuilder:
		// Handle as single-element list
		b.Append(true)
		valueBuilder := b.ValueBuilder()
		if sb, ok := valueBuilder.(*array.StringBuilder); ok {
			sb.Append(cast.ToString(val))
		} else {
			valueBuilder.AppendNull()
		}
	case *array.ListViewBuilder:
		// Handle as single-element list view
		valueBuilder := b.ValueBuilder()
		if sb, ok := valueBuilder.(*array.StringBuilder); ok {
			sb.Append(cast.ToString(val))
		} else {
			valueBuilder.AppendNull()
		}
		b.Append(true)
	case *array.MapBuilder:
		// Maps need key-value pairs
		// For simplicity, use the value as both key and value
		b.Append(true)
		keyBuilder := b.KeyBuilder()
		itemBuilder := b.ItemBuilder()
		if kb, ok := keyBuilder.(*array.StringBuilder); ok {
			kb.Append(cast.ToString(val))
		} else {
			keyBuilder.AppendNull()
		}
		if ib, ok := itemBuilder.(*array.StringBuilder); ok {
			ib.Append(cast.ToString(val))
		} else {
			itemBuilder.AppendNull()
		}
	case *array.MonthDayNanoIntervalBuilder:
		// MonthDayNanoInterval expects months, days, and nanoseconds
		tVal, _ := cast.ToTimeE(val)
		// Simple approximation: use 0 months, convert to days and nanos
		days := int32(tVal.Unix() / 86400)
		nanos := int64((tVal.Unix() % 86400) * 1e9)
		b.Append(arrow.MonthDayNanoInterval{Months: 0, Days: days, Nanoseconds: nanos})
	case *array.MonthIntervalBuilder:
		// Convert to months (approximate)
		tVal, _ := cast.ToTimeE(val)
		months := int32(tVal.Unix() / (86400 * 30))
		b.Append(arrow.MonthInterval(months))
	case *array.NullBuilder:
		// Null builder always appends null
		b.AppendNull()
	case *array.NullDictionaryBuilder:
		// Null dictionary builder always appends null
		b.AppendNull()
	case *array.RunEndEncodedBuilder:
		// Run-end encoded arrays need the value builder
		// This is complex and rarely used, so we'll skip for now
		b.AppendNull()
	case *array.SparseUnionBuilder:
		// Sparse unions require type code
		// For now, append to the first child (string type)
		b.Append(0)
		child := b.Child(0)
		if sb, ok := child.(*array.StringBuilder); ok {
			sb.Append(cast.ToString(val))
		} else {
			child.AppendNull()
		}
	case *array.StringBuilder:
		b.Append(cast.ToString(val))
	case *array.StringViewBuilder:
		b.Append(cast.ToString(val))
	case *array.StructBuilder:
		// Struct builder needs to append to each field
		// For simplicity, convert value to string and append to all string fields
		b.Append(true)
		for i := 0; i < b.NumField(); i++ {
			fieldBuilder := b.FieldBuilder(i)
			if sb, ok := fieldBuilder.(*array.StringBuilder); ok {
				sb.Append(cast.ToString(val))
			} else {
				fieldBuilder.AppendNull()
			}
		}
	case *array.Time32Builder:
		tVal, _ := parseTimeOfDayE(val)
		// Time32 can be seconds or milliseconds since midnight
		dt := b.Type().(*arrow.Time32Type)
		if dt.Unit == arrow.Second {
			seconds := int32(tVal.Hour()*3600 + tVal.Minute()*60 + tVal.Second())
			b.Append(arrow.Time32(seconds))
		} else { // Millisecond
			millis := int32((tVal.Hour()*3600+tVal.Minute()*60+tVal.Second())*1000 + tVal.Nanosecond()/1e6)
			b.Append(arrow.Time32(millis))
		}
	case *array.Time64Builder:
		tVal, _ := parseTimeOfDayE(val)
		// Time64 can be microseconds or nanoseconds since midnight
		dt := b.Type().(*arrow.Time64Type)
		if dt.Unit == arrow.Microsecond {
			micros := int64((tVal.Hour()*3600+tVal.Minute()*60+tVal.Second())*1e6 + tVal.Nanosecond()/1000)
			b.Append(arrow.Time64(micros))
		} else { // Nanosecond
			nanos := int64((tVal.Hour()*3600+tVal.Minute()*60+tVal.Second())*1e9 + tVal.Nanosecond())
			b.Append(arrow.Time64(nanos))
		}
	case *array.TimestampBuilder:
		tVal, _ := cast.ToTimeE(val)
		// A zone-less arrow timestamp stores a wall clock, not an instant. Shift
		// the label onto UTC so the digits survive; taking the epoch instead would
		// re-express the value in UTC and move the wall clock by the offset.
		if tsType, ok := b.Type().(*arrow.TimestampType); ok && tsType.TimeZone == "" {
			tVal = time.Date(tVal.Year(), tVal.Month(), tVal.Day(), tVal.Hour(),
				tVal.Minute(), tVal.Second(), tVal.Nanosecond(), time.UTC)
		}
		switch col.Metadata["timeUnit"] {
		case "s":
			b.Append(arrow.Timestamp(tVal.Unix()))
		case "ms":
			b.Append(arrow.Timestamp(tVal.UnixMilli()))
		case "us":
			b.Append(arrow.Timestamp(tVal.UnixMicro()))
		case "ns":
			b.Append(arrow.Timestamp(tVal.UnixNano()))
		default:
			b.Append(arrow.Timestamp(tVal.UnixMicro())) // iceberg does not support nano, micro as default
		}
	case *array.Uint16Builder:
		b.Append(cast.ToUint16(val))
	case *array.Uint32Builder:
		b.Append(cast.ToUint32(val))
	case *array.Uint64Builder:
		b.Append(cast.ToUint64(val))
	case *array.Uint8Builder:
		b.Append(cast.ToUint8(val))
	case *extensions.UUIDBuilder:
		// UUID builder expects a 16-byte array
		uuidStr := cast.ToString(val)
		// Remove hyphens from UUID string
		uuidStr = strings.ReplaceAll(uuidStr, "-", "")
		if len(uuidStr) == 32 {
			// Convert hex string to bytes
			var uuidBytes [16]byte
			for i := 0; i < 16; i++ {
				byte, _ := strconv.ParseUint(uuidStr[i*2:i*2+2], 16, 8)
				uuidBytes[i] = uint8(byte)
			}
			b.Append(uuidBytes)
		} else {
			b.AppendNull()
		}
	}
}

// arrowDeclaredTypeKey names the arrow field metadata that carries a timestamp
// column's declared iop type across the cache round trip.
const arrowDeclaredTypeKey = "sling:declaredType"

// arrowSchemaTimeZone returns the zone to record in a timestamp field's schema.
// Uses the column's "timeZone" metadata when present (set on read, or by
// producers that know the connection's `loc`), defaulting to UTC so behaviour
// is unchanged for columns that carry no zone.
func arrowSchemaTimeZone(col Column) string {
	if tz := col.Metadata["timeZone"]; tz != "" {
		return tz
	}
	// A datetime with no zone of its own stays zone-less. Defaulting it to UTC
	// would relabel its wall clock. When a zone is supplied the declared type
	// keeps it from being promoted to timestampz.
	if col.Type == DatetimeType {
		return ""
	}
	return "UTC"
}

// arrowTimestampLocation resolves the zone recorded in an arrow timestamp
// schema. Falls back to UTC when the zone is absent or not loadable, which
// preserves the previous behaviour for schemas that carry no zone.
func arrowTimestampLocation(tsType *arrow.TimestampType) *time.Location {
	if tsType == nil || tsType.TimeZone == "" {
		return time.UTC
	}
	if loc, err := time.LoadLocation(tsType.TimeZone); err == nil {
		return loc
	}
	return time.UTC
}

// GetValueFromArrowArray extracts a value from an arrow array at the given index
func GetValueFromArrowArray(arr arrow.Array, idx int) any {
	if arr.IsNull(idx) {
		return nil
	}

	switch a := arr.(type) {

	case *array.Binary:
		return string(a.Value(idx))
	case *array.BinaryView:
		return string(a.Value(idx))
	case *array.Boolean:
		return a.Value(idx)
	case *array.Date32:
		days := a.Value(idx)
		switch days { // the infinity values of DuckDB and Postgres
		case math.MaxInt32:
			return "infinity"
		case -math.MaxInt32, math.MinInt32:
			return "-infinity"
		}
		return time.Unix(int64(days)*86400, 0).UTC()
	case *array.Date64:
		ms := a.Value(idx)
		return time.Unix(int64(ms)/1000, (int64(ms)%1000)*1000000).UTC()
	case *array.DayTimeInterval:
		val := a.Value(idx)
		// Return as a duration combining days and milliseconds
		return time.Duration(int64(val.Days)*86400*1e9 + int64(val.Milliseconds)*1e6)
	case *array.Decimal128:
		val := a.Value(idx)
		// Convert decimal128 to string representation
		dt := a.DataType().(*arrow.Decimal128Type)
		return decimal128ToString(val, int(dt.Precision), int(dt.Scale))
	case *array.Decimal256:
		val := a.Value(idx)
		// Convert decimal256 to string representation
		dt := a.DataType().(*arrow.Decimal256Type)
		return decimal256ToString(val, int(dt.Precision), int(dt.Scale))
	case *array.DenseUnion:
		// Get the child array and value
		typeCode := a.TypeCode(idx)
		childID := a.ChildID(idx)
		child := a.Field(int(typeCode))
		return GetValueFromArrowArray(child, int(childID))
	case *array.Duration:
		val := a.Value(idx)
		dt := a.DataType().(*arrow.DurationType)
		switch dt.Unit {
		case arrow.Second:
			return time.Duration(val) * time.Second
		case arrow.Millisecond:
			return time.Duration(val) * time.Millisecond
		case arrow.Microsecond:
			return time.Duration(val) * time.Microsecond
		case arrow.Nanosecond:
			return time.Duration(val)
		}
		return time.Duration(val)
	case *array.FixedSizeBinary:
		return a.Value(idx)
	case *array.FixedSizeList:
		// Return as a slice of values
		listSize := a.DataType().(*arrow.FixedSizeListType).Len()
		start := idx * int(listSize)
		values := make([]any, listSize)
		valueArray := a.ListValues()
		for i := 0; i < int(listSize); i++ {
			values[i] = GetValueFromArrowArray(valueArray, start+i)
		}
		return values
	case *array.Float16:
		return float64(a.Value(idx).Float32())
	case *array.Float32:
		return float64(a.Value(idx))
	case *array.Float64:
		return a.Value(idx)
	case *array.Int16:
		return int64(a.Value(idx))
	case *array.Int32:
		return int64(a.Value(idx))
	case *array.Int64:
		return a.Value(idx)
	case *array.Int8:
		return int64(a.Value(idx))
	case *array.LargeList:
		// Return as a slice of values
		if a.IsNull(idx) {
			return nil
		}
		start, end := a.ValueOffsets(idx)
		values := make([]any, end-start)
		valueArray := a.ListValues()
		for i := int64(0); i < end-start; i++ {
			values[i] = GetValueFromArrowArray(valueArray, int(start+i))
		}
		return values
	case *array.LargeListView:
		// Return as a slice of values
		if a.IsNull(idx) {
			return nil
		}
		start, size := a.ValueOffsets(idx)
		values := make([]any, size)
		valueArray := a.ListValues()
		for i := int64(0); i < size; i++ {
			values[i] = GetValueFromArrowArray(valueArray, int(start+i))
		}
		return values
	case *array.LargeString:
		// TODO: arrow-go returns a string that aliases the record buffer, so a
		// value kept past the record's Release() (nested strings) can dangle.
		// The lane never reaches this path; fix with strings.Clone when a
		// nested-string consumer lands.
		return a.Value(idx)
	case *array.List:
		// Return as a slice of values
		if a.IsNull(idx) {
			return nil
		}
		start, end := a.ValueOffsets(idx)
		values := make([]any, end-start)
		valueArray := a.ListValues()
		for i := 0; i < int(end-start); i++ {
			values[i] = GetValueFromArrowArray(valueArray, int(start)+i)
		}
		return values
	case *array.ListView:
		// Return as a slice of values
		if a.IsNull(idx) {
			return nil
		}
		start, size := a.ValueOffsets(idx)
		values := make([]any, size)
		valueArray := a.ListValues()
		for i := 0; i < int(size); i++ {
			values[i] = GetValueFromArrowArray(valueArray, int(start)+i)
		}
		return values
	case *array.Map:
		// Return as a map
		if a.IsNull(idx) {
			return nil
		}
		start, end := a.ValueOffsets(idx)
		result := make(map[any]any)
		keyArray := a.Keys()
		itemArray := a.Items()
		for i := start; i < end; i++ {
			key := GetValueFromArrowArray(keyArray, int(i))
			value := GetValueFromArrowArray(itemArray, int(i))
			result[key] = value
		}
		return result
	case *array.MonthDayNanoInterval:
		val := a.Value(idx)
		// Return as a duration combining months, days and nanoseconds
		// Approximate: 1 month = 30 days
		days := int64(val.Months)*30 + int64(val.Days)
		return time.Duration(days*86400*1e9 + val.Nanoseconds)
	case *array.MonthInterval:
		val := a.Value(idx)
		// Return as days (approximate: 1 month = 30 days)
		return int32(val) * 30
	case *array.Null:
		return nil
	case *array.RunEndEncoded:
		// Get the physical index and return value from values array
		physicalIdx := a.GetPhysicalIndex(idx)
		return GetValueFromArrowArray(a.Values(), physicalIdx)
	case *array.SparseUnion:
		// Get the type code and return value from corresponding child
		typeCode := a.TypeCode(idx)
		child := a.Field(int(typeCode))
		return GetValueFromArrowArray(child, idx)
	case *array.String:
		return a.Value(idx)
	case *array.StringView:
		return a.Value(idx)
	case *array.Struct:
		// Return as a map of field names to values
		if a.IsNull(idx) {
			return nil
		}
		result := make(map[string]any)
		dt := a.DataType().(*arrow.StructType)
		for i := 0; i < a.NumField(); i++ {
			field := dt.Field(i)
			fieldArray := a.Field(i)
			result[field.Name] = GetValueFromArrowArray(fieldArray, idx)
		}
		return result
	case *array.Time32:
		val := a.Value(idx)
		dt := a.DataType().(*arrow.Time32Type)
		// Convert to time since midnight
		if dt.Unit == arrow.Second {
			seconds := int64(val)
			return time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(seconds) * time.Second)
		} else { // Millisecond
			millis := int64(val)
			return time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(millis) * time.Millisecond)
		}
	case *array.Time64:
		val := a.Value(idx)
		dt := a.DataType().(*arrow.Time64Type)
		// Convert to time since midnight
		if dt.Unit == arrow.Microsecond {
			micros := int64(val)
			return time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(micros) * time.Microsecond)
		} else { // Nanosecond
			nanos := int64(val)
			return time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(nanos))
		}
	case *array.Timestamp:
		val := a.Value(idx)
		switch val { // the infinity values of DuckDB and Postgres
		case math.MaxInt64:
			return "infinity"
		case -math.MaxInt64, math.MinInt64:
			return "-infinity"
		}
		tsType := a.DataType().(*arrow.TimestampType)
		// Restore the schema's zone, not UTC. The instant is the same either
		// way, but the label is written out with RFC3339Nano and becomes the
		// stored offset in targets like Snowflake TIMESTAMP_TZ. Forcing UTC
		// here made CDC rows land as +00:00 while snapshot rows of the same
		// table kept the connection's offset.
		loc := arrowTimestampLocation(tsType)
		switch tsType.Unit {
		case arrow.Second:
			return time.Unix(int64(val), 0).In(loc)
		case arrow.Millisecond:
			return time.UnixMilli(int64(val)).In(loc)
		case arrow.Microsecond:
			return time.UnixMicro(int64(val)).In(loc)
		case arrow.Nanosecond:
			return time.Unix(0, int64(val)).In(loc)
		}
	case *array.Uint16:
		return int64(a.Value(idx))
	case *array.Uint32:
		return int64(a.Value(idx))
	case *array.Uint64:
		return a.Value(idx)
	case *array.Uint8:
		return int64(a.Value(idx))

	default:
		// For any other type, convert to string
		return arr.ValueStr(idx)
	}

	return nil
}

// parseDecimal128 parses a plain decimal text ([+-]digits[.digits]) to a
// value with the given scale, without big.Rat. It returns false for other
// forms (exponents, NaN, separators), for more fraction digits than scale,
// and for more than 38 digits. The caller then uses big.Rat.
func parseDecimal128(s string, scale int32) (decimal128.Num, bool) {
	neg := false
	if s != "" && (s[0] == '-' || s[0] == '+') {
		neg = s[0] == '-'
		s = s[1:]
	}

	var hi, lo uint64
	digits, intDigits, fracDigits := 0, 0, -1
	mul10Add := func(d uint64) {
		if hi == 0 && lo <= (math.MaxUint64-9)/10 {
			lo = lo*10 + d
			return
		}
		h, l := bits.Mul64(lo, 10)
		l, c := bits.Add64(l, d, 0)
		hi, lo = hi*10+h+c, l
	}

	for i := 0; i < len(s); i++ {
		ch := s[i]
		switch {
		case ch >= '0' && ch <= '9':
			if fracDigits >= 0 {
				fracDigits++
			} else {
				intDigits++
			}
			if digits > 0 || ch != '0' {
				digits++
			}
			mul10Add(uint64(ch - '0'))
		case ch == '.' && fracDigits < 0:
			fracDigits = 0
		default:
			return decimal128.Num{}, false
		}
	}

	if fracDigits < 0 {
		fracDigits = 0
	} else if fracDigits == 0 {
		return decimal128.Num{}, false
	}
	pad := int(scale) - fracDigits
	if intDigits == 0 || pad < 0 || digits+pad > 38 {
		return decimal128.Num{}, false
	}
	for ; pad > 0; pad-- {
		mul10Add(0)
	}

	num := decimal128.New(int64(hi), lo)
	if neg {
		num = num.Negate()
	}
	return num, true
}

// decimal128ToString converts a Decimal128 value to its string representation
func decimal128ToString(val decimal128.Num, precision, scale int) string {
	// Convert back to big.Int
	bi := val.BigInt()

	// Convert to string
	str := bi.String()
	negative := false
	if str[0] == '-' {
		negative = true
		str = str[1:]
	}

	// Pad with zeros if necessary
	if len(str) <= scale {
		str = strings.Repeat("0", scale-len(str)+1) + str
	}

	// Insert decimal point
	if scale > 0 {
		str = str[:len(str)-scale] + "." + str[len(str)-scale:]
	}

	// Add negative sign back if needed
	if negative {
		str = "-" + str
	}

	return str
}

func decimal256ToString(val decimal256.Num, precision, scale int) string {
	// Convert back to big.Int
	bi := val.BigInt()

	// Convert to string
	str := bi.String()
	negative := false
	if str[0] == '-' {
		negative = true
		str = str[1:]
	}

	// Pad with zeros if necessary
	if len(str) <= scale {
		str = strings.Repeat("0", scale-len(str)+1) + str
	}

	// Insert decimal point
	if scale > 0 {
		str = str[:len(str)-scale] + "." + str[len(str)-scale:]
	}

	// Add negative sign back if needed
	if negative {
		str = "-" + str
	}

	return str
}
