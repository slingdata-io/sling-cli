package iop

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"unicode"

	"github.com/flarco/g"
	"github.com/flarco/g/csv"
	"golang.org/x/text/runes"
	"golang.org/x/text/transform"
	"golang.org/x/text/unicode/norm"
)

// CsvCleanupMaxLineSize is the max line size when \r line breaks are cleaned up.
var CsvCleanupMaxLineSize = 256 * 1024 * 1024

// CSV is a csv object
type CSV struct {
	Path            string
	NoHeader        bool
	SkipLines       int
	Delimiter       string
	Escape          string
	Quote           string
	FieldsPerRecord int
	Columns         []Column
	File            *os.File
	Data            Dataset
	Reader          io.Reader
	Config          map[string]string
	NoDebug         bool
	bytes           int64
	noInfer         bool
	cleanup         bool
}

// CleanHeaderRow cleans the header row from incompatible characters
func CleanHeaderRow(header []string) []string {
	// replace any other chars than regex expression
	regexAllow := *regexp.MustCompile(`[^\p{L}\p{N}_]`)
	fieldMap := map[string]string{}

	transformer := transform.Chain(norm.NFD, runes.Remove(runes.In(unicode.Mn)), norm.NFC)
	for i, field := range header {
		field = strings.TrimSpace(field)
		field = strings.TrimSuffix(strings.TrimPrefix(field, `"`), `"`)
		field, _, _ = transform.String(transformer, field)

		// clean up undesired character
		field = regexAllow.ReplaceAllString(field, "`") // temporary so we can trim
		field = strings.TrimRight(strings.TrimLeft(field, "`"), "`")
		field = strings.ReplaceAll(field, "`", "_")

		// any header with numbers first, add underscore
		if regexFirstDigit.Match([]byte(field)) {
			field = "_" + field
		}
		if field == "" {
			field = "col"
		}

		// avoid duplicates
		j := 1
		newField := field
		// compare case-insensitively since the header is lowercased below
		for fieldMap[strings.ToLower(newField)] != "" {
			newField = g.F("%s%d", field, j)
			j++
		}

		fieldMap[strings.ToLower(newField)] = field
		header[i] = strings.ToLower(newField)
	}

	return header
}

// ReadCsv reads CSV and returns dataset
func ReadCsv(path string) (Dataset, error) {
	file, err := os.Open(path)
	if err != nil {
		return NewDataset(nil), err
	}

	csv1 := CSV{
		File: file,
	}

	ds, err := csv1.ReadStream()
	if err != nil {
		return NewDataset(nil), err
	}

	data, err := ds.Collect(0)

	return data, err
}

// ReadCsvStream reads CSV and returns datasream
func ReadCsvStream(path string) (ds *Datastream, err error) {

	csv1 := CSV{
		Path: path,
	}

	stat, err := os.Stat(path)
	if err != nil {
		err = g.Error(err, "Invalid path: "+path)
		return
	}

	csv1.bytes = stat.Size()

	return csv1.ReadStream()
}

// InferSchema returns a sample of n rows
func (c *CSV) InferSchema() error {
	data, err := c.Sample(1000)
	if err != nil {
		return err
	}

	data.InferColumnTypes()
	c.Columns = data.Columns

	return nil
}

// Sample returns a sample of n rows
func (c *CSV) Sample(n int) (Dataset, error) {
	var data Dataset

	ds, err := c.ReadStream()
	if err != nil {
		return data, err
	}

	data.Result = nil
	data.Columns = ds.Columns
	data.Rows = [][]interface{}{}
	count := 0
	for row := range ds.Rows() {
		count++
		if count > n {
			break
		}
		data.Rows = append(data.Rows, row)
	}

	c.File = nil

	return data, nil
}

// ReadStream returns the read CSV stream with Line 1 as header
func (c *CSV) Read() (data Dataset, err error) {
	ds, err := c.ReadStream()
	if err != nil {
		return data, g.Error(err, "Error reading csv stream")
	}

	c.Data, err = ds.Collect(0)
	if err != nil {
		return c.Data, g.Error(err, "Error collecting")
	}
	c.Data.NoDebug = c.NoDebug
	return c.Data, err
}

// SetFields sets the fields
func (c *CSV) SetFields(fields []string) {
	c.Columns = make([]Column, len(fields))

	for i, field := range fields {
		c.Columns[i] = Column{
			Name:     field,
			Position: i + 1,
			Type:     "",
		}
	}
}

func (c *CSV) getReader() (r csv.CsvReaderLike, err error) {
	var reader2, reader3, reader4 io.Reader

	// skip lines before parsing
	if c.SkipLines > 0 {
		br := bufio.NewReader(c.Reader)
		for i := 0; i < c.SkipLines; i++ {
			if _, err := br.ReadString('\n'); err != nil {
				g.LogError(err, "could not skip lines")
				break // EOF — fewer lines than SkipLines
			}
		}
		c.Reader = br
	}

	testBytes, reader2, err := g.Peek(c.Reader, 0)
	if err != nil {
		g.LogError(err, "could not Peek")
		err = nil
		reader2 = c.Reader
	}

	// g.Trace("testBytes:\n%s", string(testBytes))

	if !c.cleanup {
		// detect \r chars that need cleanup
		c.cleanup = detectCarrRet(testBytes)
	}

	if c.cleanup {
		// needs clean up
		g.Warn("end of line carriage returns detected. Cleaning up")
		scanner := bufio.NewScanner(reader2)
		scanner.Buffer(make([]byte, 0, bufio.MaxScanTokenSize), CsvCleanupMaxLineSize)
		scanner.Split(ScanCarrRet)

		var pw *io.PipeWriter
		reader3, pw = io.Pipe()
		go func() {
			for scanner.Scan() {
				lineByte := append(scanner.Bytes(), '\n')
				// g.P(string(lineByte))
				if len(bytes.TrimSpace(lineByte)) != 0 {
					pw.Write(lineByte)
				}
			}
			// surface scan errors to the reader, otherwise it sees a clean EOF.
			// A nil error closes the pipe normally.
			pw.CloseWithError(scanner.Err())
		}()
	} else {
		reader3 = reader2
	}

	numCols := c.FieldsPerRecord
	if c.Delimiter == "" || numCols <= 0 {
		var deli rune
		deli, numCols, err = detectDelimiter(string(c.Delimiter), testBytes)

		if c.Delimiter == "" {
			if err != nil {
				g.Debug(`could not detect delimiter. Using ","`)
				c.Delimiter = ","
			} else {
				if !c.NoDebug {
					g.Debug("delimiter auto-detected: %#v", string(deli))
				}
				c.Delimiter = string(deli)
			}
		}
		if c.FieldsPerRecord <= 0 {
			// detectDelimiter may pick a delimiter other than the one used to
			// read, so count the columns with the delimiter that is used
			numCols = countColumns(c.Delimiter, testBytes)
			if !c.NoDebug {
				g.Trace("number-cols detected: %d", numCols)
			}
		}
		err = nil
	}

	// inject dummy header if none present
	if c.NoHeader {
		if numCols == 0 {
			return nil, g.Error("Unable to detect number of columns since `header=false`. Need to pass property `fields_per_rec`")
		}
		header := strings.Join(CreateDummyFields(numCols), string(c.Delimiter))
		reader4 = io.MultiReader(strings.NewReader(header+"\n"), reader3)
	} else {
		reader4 = reader3
	}

	if c.Escape != "" {
		options := csv.CsvOptions{}
		options.Delimiter = c.Delimiter
		options.Escape = []byte(c.Escape)[0]

		if c.Quote != "" {
			options.Quote = []byte(c.Quote)[0]
		}

		return csv.NewCsv(options).NewReader(reader4), nil
	}

	reader5 := csv.NewReader(reader4)
	reader5.LazyQuotes = true
	reader5.ReuseRecord = true
	reader5.FieldsPerRecord = c.FieldsPerRecord
	// r.TrimLeadingSpace = true
	// r.TrailingComma = true
	reader5.Comma = c.Delimiter

	return reader5, err
}

// CreateDummyFields creates dummy columns for csvs with no header row
func CreateDummyFields(numCols int) (cols []string) {
	colFmt := "col_%03d"
	cols = make([]string, numCols)
	for i := 0; i < numCols; i++ {
		cols[i] = fmt.Sprintf(colFmt, i+1)
	}
	return cols
}

// ReadStream returns the read CSV stream with Line 1 as header
func (c *CSV) ReadStream() (ds *Datastream, err error) {
	return c.ReadStreamContext(context.Background())
}

// ReadStream returns the read CSV stream with Line 1 as header
func (c *CSV) ReadStreamContext(ctx context.Context) (ds *Datastream, err error) {

	ds = NewDatastreamContext(ctx, c.Columns)

	if c.File == nil && c.Reader == nil {
		file, err := os.Open(c.Path)
		if err != nil {
			return ds, g.Error(err, "cannot open: %#v", c.Path)
		}
		c.File = file
		c.Reader = bufio.NewReader(c.File)
	} else if c.File != nil {
		c.Reader = bufio.NewReader(c.File)
	}

	// decompress if needed
	c.Reader, err = AutoDecompress(c.Reader)
	if err != nil {
		err = g.Error(err, "could not AutoDecompress")
		return
	}

	r, err := c.getReader()
	if err != nil {
		return ds, g.Error(err, "Error getting CSV reader")
	}

	row0, err := r.Read()
	if err == io.EOF {
		g.Warn("csv stream provided is empty (%s)", c.Path)
		ds.SetReady()
		ds.Close()
		return ds, nil
	} else if err != nil {
		return ds, g.Error(err, "could not read from Reader")
	}
	c.SetFields(CleanHeaderRow(row0))

	nextFunc := func(it *Iterator) bool {
		if it.Closed {
			return false
		}

		row, err := r.Read()
		if err == io.EOF {
			c.File.Close()
			return false
		} else if err != nil {
			if !strings.Contains(err.Error(), "file already closed") {
				it.Context.CaptureErr(g.Error(err, "Error reading file"))
			}
			return false
		}

		it.Row = make([]interface{}, len(row))
		var val interface{}
		for i, val0 := range row {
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
			it.Row[i] = val
		}

		return true
	}

	ds = NewDatastreamIt(context.Background(), c.Columns, nextFunc)
	ds.SetConfig(c.Config)
	ds.NoDebug = c.NoDebug

	err = ds.Start()
	if err != nil {
		return ds, g.Error(err, "could start datastream")
	}
	return
}

// WriteStream to CSV file
func (c *CSV) WriteStream(ds *Datastream) (cnt uint64, err error) {

	if c.File == nil {
		file, err := os.Create(c.Path)
		if err != nil {
			return cnt, err
		}
		c.File = file
	}

	defer c.File.Close()

	w := csv.NewWriter(c.File)
	if c.Delimiter != "" {
		w.Comma = c.Delimiter
	}

	// header row to lower case
	fields := []string{}
	for _, field := range ds.GetFields(true, true) {
		fields = append(fields, strings.ToLower(field))
	}
	_, err = w.Write(fields)
	if err != nil {
		return cnt, g.Error(err, "error write row to csv file")
	}

	for row0 := range ds.Rows() {
		cnt++
		row := make([]string, len(row0))
		for i, val := range row0 {
			row[i] = ds.Sp.CastToStringCSV(i, val, ds.Columns[i].Type)
		}
		_, err = w.Write(row)
		if err != nil {
			return cnt, g.Error(err, "error write row to csv file")
		}
		w.Flush()
	}
	return cnt, nil
}

// NewReader creates a Reader
func (c *CSV) NewReader() (*io.PipeReader, error) {
	pipeR, pipeW := io.Pipe()
	ds, err := c.ReadStream()
	if err != nil {
		return nil, err
	}

	go func() {
		w := csv.NewWriter(pipeW)

		_, err := w.Write(ds.GetFields(true, true))
		if err != nil {
			ds.Context.CaptureErr(g.Error(err, "Error writing ds.Fields"))
			ds.Context.Cancel()
			pipeW.Close()
		}

		for row0 := range ds.Rows() {
			// convert to csv string
			row := make([]string, len(row0))
			for i, val := range row0 {
				row[i] = ds.Sp.CastToStringCSV(i, val, ds.Columns[i].Type)
			}
			_, err := w.Write(row)
			if err != nil {
				ds.Context.CaptureErr(g.Error(err, "Error w.Write(row)"))
				ds.Context.Cancel()
				break
			}
			w.Flush()
		}
		pipeW.Close()
	}()

	return pipeR, nil
}

// ScanCarrRet splits lines on \r, \n or \r\n.
func ScanCarrRet(data []byte, atEOF bool) (advance int, token []byte, err error) {
	if atEOF && len(data) == 0 {
		return 0, nil, nil
	}
	if i := bytes.IndexAny(data, "\r\n"); i >= 0 {
		if data[i] == '\r' && i+1 < len(data) && data[i+1] == '\n' {
			return i + 2, data[:i], nil
		}
		return i + 1, data[:i], nil
	}
	// If we're at EOF, we have a final, non-terminated line. Return it.
	if atEOF {
		return len(data), data, nil
	}
	// Request more data.
	return 0, nil, nil
}

// detectCarrRet reports if lone \r is the line break. A few \r in quoted
// values of a \n file do not count.
func detectCarrRet(testBytes []byte) bool {
	loneCR, lf := 0, 0
	for i, b := range testBytes {
		switch b {
		case '\n':
			lf++
		case '\r':
			if i+1 < len(testBytes) && testBytes[i+1] != '\n' {
				loneCR++
			}
		}
	}
	return loneCR > 0 && loneCR >= lf
}

// countColumns returns the largest number of fields of the sample rows when
// they are split with delimiter
func countColumns(delimiter string, testBytes []byte) (numCols int) {
	csvR := csv.NewReader(strings.NewReader(sampleRows(testBytes)))
	csvR.LazyQuotes = true
	csvR.Comma = delimiter
	for {
		row, err := csvR.Read()
		if err != nil {
			return
		}
		if len(row) > numCols {
			numCols = len(row)
		}
	}
}

// sampleRows removes the last line of the sample, which may be cut
func sampleRows(testBytes []byte) string {
	testString := string(testBytes)
	lines := strings.Split(testString, "\n")
	if len(lines) > 2 {
		// here we are cutting the lines in attempt to have a "complete" row
		// however, this backfires when cutting a line when quote is escaped
		testString = strings.Join(lines[:len(lines)-1], "\n")
	}
	return testString
}

func detectDelimiter(delimiter string, testBytes []byte) (bestDeli rune, numCols int, err error) {
	bestDeli = ','
	deliSuggested := false
	if delimiter != "" {
		bestDeli = []rune(delimiter)[0]
		deliSuggested = true
	}

	deliList := []rune{',', '\t', '|', ';'}
	if deliSuggested {
		deliList = append([]rune{bestDeli}, deliList...)
	}

	type stats struct {
		total float64
		count float64
		max   int
	}

	testCsvRowStats := make([]stats, len(deliList))
	eG := g.ErrorGroup{}

	// remove last line
	testString := sampleRows(testBytes)

	errMap := map[rune]error{}
	for i, d := range deliList {
		var csvErr error
		var row []string
		csvR := csv.NewReader(strings.NewReader(testString))
		csvR.LazyQuotes = true
		csvR.Comma = string(d)
		for {
			row, csvErr = csvR.Read()
			if csvErr == io.EOF {
				csvErr = nil
				break
			} else if csvErr != nil {
				// g.Trace("failed delimiter detection for %#v: %s", string(d), csvErr.Error())
				errMap[d] = csvErr
				eG.Capture(errMap[d])
				break
			}
			testCsvRowStats[i].total = testCsvRowStats[i].total + float64(len(row))
			testCsvRowStats[i].count++
			if len(row) > testCsvRowStats[i].max {
				testCsvRowStats[i].max = len(row)
			}
		}
	}

	var maxRowNumAvg float64
	for i, RowStats := range testCsvRowStats {
		d := deliList[i]
		avg := RowStats.total / RowStats.count
		if avg > maxRowNumAvg {
			maxRowNumAvg = avg
			bestDeli = d
			numCols = RowStats.max
		}
	}

	if numCols <= 1 || len(eG.Errors) == len(deliList) {
		err = errors.New("could not detect delimiter")
		return
	}

	return
}
