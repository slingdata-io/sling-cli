package iop

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestArrowBackedReaderColumnProjection(t *testing.T) {
	sourceColumns := Columns{
		{Name: "left", Type: StringType, Position: 1},
		{Name: "right", Type: StringType, Position: 2},
	}
	type rowWriter interface {
		WriteRow([]any) error
		Close() error
	}
	type rowReader interface {
		Columns() Columns
		nextFunc(*Iterator) bool
	}
	for _, format := range []string{"arrow", "parquet"} {
		t.Run(format, func(t *testing.T) {
			var buf bytes.Buffer
			var writer rowWriter
			var err error
			switch format {
			case "arrow":
				writer, err = NewArrowWriter(&buf, sourceColumns)
			case "parquet":
				writer, err = NewParquetArrowWriter(&buf, sourceColumns, compress.Codecs.Uncompressed)
			}
			require.NoError(t, err)
			require.NoError(t, writer.WriteRow([]any{"A", "B"}))
			require.NoError(t, writer.Close())
			path := filepath.Join(t.TempDir(), "input."+format)
			require.NoError(t, os.WriteFile(path, buf.Bytes(), 0600))

			for _, tc := range []struct {
				name     string
				selected []string
				names    []string
				row      []any
			}{
				{"reordered", []string{"right", "left"}, []string{"right", "left"}, []any{"B", "A"}},
				{"unselected", nil, []string{"left", "right"}, []any{"A", "B"}},
				{"subset", []string{"right"}, []string{"right"}, []any{"B"}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					file, err := os.Open(path)
					require.NoError(t, err)
					defer file.Close()

					var reader rowReader
					switch format {
					case "arrow":
						reader, err = NewArrowFileReader(file, tc.selected)
					case "parquet":
						reader, err = NewParquetArrowReader(file, tc.selected)
					}
					require.NoError(t, err)

					columns := reader.Columns()
					ds := NewDatastreamContext(context.Background(), columns)
					it := ds.NewIterator(columns, reader.nextFunc)
					assert.Equal(t, tc.names, columns.Names())
					require.True(t, it.next())
					assert.Equal(t, tc.row, it.Row)
					assert.False(t, it.next())
					require.NoError(t, it.Context.Err())
				})
			}
		})
	}
}
