package database

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/athena"
	"github.com/flarco/g"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/spf13/cast"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAthenaGetSQLColumnsReadsNoRows(t *testing.T) {
	var probe string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		switch strings.TrimPrefix(r.Header.Get("X-Amz-Target"), "AmazonAthena.") {
		case "StartQueryExecution":
			body, _ := io.ReadAll(r.Body)
			in := g.M()
			g.Unmarshal(string(body), &in)
			probe = cast.ToString(in["QueryString"])
			w.Write([]byte(`{"QueryExecutionId":"q1"}`))
		case "GetQueryExecution":
			w.Write([]byte(`{"QueryExecution":{"Status":{"State":"SUCCEEDED"}}}`))
		case "GetQueryResults": // a header row and no data
			w.Write([]byte(`{"ResultSet":{
				"Rows":[{"Data":[{"VarCharValue":"day"},{"VarCharValue":"n"},{"VarCharValue":"total"}]}],
				"ResultSetMetadata":{"ColumnInfo":[
					{"Name":"day","Type":"date"},
					{"Name":"n","Type":"bigint"},
					{"Name":"total","Type":"decimal","Precision":20,"Scale":2}]}}}`))
		}
	}))
	defer srv.Close()

	conn := &AthenaConn{StagingLocation: "s3://b/stage"}
	conn.BaseConn.Type = dbio.TypeDbAthena
	conn.context = g.NewContext(context.Background())
	conn.properties = map[string]string{"connected": "true"}
	conn.Client = athena.New(athena.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(srv.URL),
		Credentials:  credentials.NewStaticCredentialsProvider("k", "s", ""),
	})
	instance := Connection(conn)
	conn.instance = &instance

	for _, sql := range []string{
		"select day, count(*) as n, sum(x) as total from t group by day",
		"with a as (select * from t) select day, n, total from a order by n limit 5",
		"select day, n, total from t -- comment",
	} {
		table, err := ParseTableName(sql, dbio.TypeDbAthena)
		require.NoError(t, err)

		columns, err := conn.GetSQLColumns(table)
		require.NoError(t, err)

		assert.Contains(t, probe, sql+"\n")
		assert.Contains(t, probe, ") as t limit 0")
		assert.Equal(t, []string{"day", "n", "total"}, columns.Names())
		assert.Equal(t, iop.DateType, columns[0].Type)
		assert.Equal(t, iop.BigIntType, columns[1].Type)
		assert.Equal(t, iop.DecimalType, columns[2].Type)
		assert.Equal(t, 20, columns[2].DbPrecision)
		assert.Equal(t, 2, columns[2].DbScale)
	}
}
