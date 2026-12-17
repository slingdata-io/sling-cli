package database

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"testing"

	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestD1InsertBatchStreamBatchLimit(t *testing.T) {
	columns := iop.NewColumnsFromFields("a", "b")
	for _, test := range []struct {
		name  string
		limit int64
		rows  int
		want  []int
	}{
		{name: "one row per request", limit: 1, rows: 3, want: []int{1, 1, 1}},
		{name: "template cap", limit: 1000, rows: 51, want: []int{1, 50}},
		{name: "no limit", rows: 3, want: []int{3}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var mu sync.Mutex
			sizes := []int{}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var payload struct {
					Params []any `json:"params"`
				}
				_ = json.NewDecoder(r.Body).Decode(&payload)
				mu.Lock()
				sizes = append(sizes, len(payload.Params)/len(columns))
				mu.Unlock()
				_, _ = w.Write([]byte(`{"success":true,"errors":[],"result":[]}`))
			}))
			defer server.Close()

			conn, err := NewConn("d1://?account_id=acc&database=db&api_token=tok")
			require.NoError(t, err)
			d1 := conn.(*D1Conn)
			d1.apiURL = server.URL
			d1.UUID = "uuid"
			d1.SetProp("connected", "true")
			var metadata Connection = d1InsertMetadata{Connection: d1, columns: columns}
			d1.instance = &metadata

			ds := iop.NewDatastream(columns)
			ds.StartBwProcessor()
			ds.Sp.Config.BatchLimit = test.limit
			go func() {
				for range test.rows {
					batch := ds.NewBatch(columns)
					batch.Push([]any{"a", "b"})
					batch.Close()
				}
				ds.Close()
			}()

			count, err := d1.InsertBatchStream("test_table", ds)
			require.NoError(t, err)
			assert.EqualValues(t, test.rows, count)
			sort.Ints(sizes)
			sort.Ints(test.want)
			assert.Equal(t, test.want, sizes)
		})
	}
}

type d1InsertMetadata struct {
	Connection
	columns iop.Columns
}

func (m d1InsertMetadata) GetTableColumns(_ *Table, _ ...string) (iop.Columns, error) {
	return m.columns, nil
}
