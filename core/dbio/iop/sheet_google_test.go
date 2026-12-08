package iop

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
	"google.golang.org/api/sheets/v4"
)

type sheetTestTransport func(*http.Request) (*http.Response, error)

func (f sheetTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestGoogleSheetWriteSheet(t *testing.T) {
	for _, tc := range []struct {
		mode string
		cell string
		want [][]any
	}{
		{
			mode: "overwrite",
			cell: "A1",
			want: [][]any{{"Name", ""}, {"New name", ""}, {"", "", ""}},
		},
		{
			mode: "append",
			cell: "A4",
			want: [][]any{{"New name"}},
		},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			var update sheets.ValueRange
			client := &http.Client{Transport: sheetTestTransport(func(req *http.Request) (*http.Response, error) {
				body := `{"sheets":[{"properties":{"title":"People"}}]}`
				switch req.Method {
				case http.MethodPut:
					require.Equal(t, "/v4/spreadsheets/test/values/People!"+tc.cell, req.URL.Path)
					require.NoError(t, json.NewDecoder(req.Body).Decode(&update))
					body = "{}"
				case http.MethodGet:
					require.Equal(t, "/v4/spreadsheets/test", req.URL.Path)
				default:
					t.Fatalf("unexpected request: %s %s", req.Method, req.URL)
				}
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
			})}
			service, err := sheets.NewService(context.Background(), option.WithHTTPClient(client))
			require.NoError(t, err)

			grid := &sheets.GridData{}
			for _, values := range [][]string{{"Name", "Old heading"}, {"Old name", "Old value"}, {"Other name", "", "Extra value"}} {
				row := &sheets.RowData{}
				for _, value := range values {
					row.Values = append(row.Values, &sheets.CellData{FormattedValue: value})
				}
				grid.RowData = append(grid.RowData, row)
			}
			sheet := &GoogleSheet{
				srv:           service,
				SpreadsheetID: "test",
				sheetObjects:  map[string]*sheets.Sheet{"People": {Data: []*sheets.GridData{grid}}},
			}

			data := NewDataset(Columns{{Name: "Name", Type: StringType}})
			data.Append([]any{"New name"})

			require.NoError(t, sheet.WriteSheet("People", data.Stream(), tc.mode))
			require.Equal(t, tc.want, update.Values)
		})
	}
}

func TestGoogleSheetGetDatasetNameWithBang(t *testing.T) {
	grid := &sheets.GridData{RowData: []*sheets.RowData{
		{Values: []*sheets.CellData{{FormattedValue: "a"}}},
		{Values: []*sheets.CellData{{FormattedValue: "1"}}},
	}}
	sheet := &GoogleSheet{
		sheetObjects: map[string]*sheets.Sheet{"Q1!Sales": {Data: []*sheets.GridData{grid}}},
		Sheets:       []string{"Q1!Sales"},
	}

	data, err := sheet.GetDataset("Q1!Sales") // nil srv: would panic if treated as a range
	require.NoError(t, err)
	require.Len(t, data.Rows, 2)

	// a real range suffix after an existing sheet name still works as a range
	var gotPath string
	client := &http.Client{Transport: sheetTestTransport(func(req *http.Request) (*http.Response, error) {
		gotPath = req.URL.Path
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"values":[["a"],["1"]]}`))}, nil
	})}
	service, err := sheets.NewService(context.Background(), option.WithHTTPClient(client))
	require.NoError(t, err)
	sheet.srv, sheet.SpreadsheetID = service, "test"
	sheet.sheetObjects["People"] = &sheets.Sheet{}
	_, err = sheet.GetDataset("People!A1:B2")
	require.NoError(t, err)
	require.Equal(t, "/v4/spreadsheets/test/values/People!A1:B2", gotPath)
}
