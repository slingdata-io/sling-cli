package filesys

import (
	"context"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"sync"
	"testing"

	gcstorage "cloud.google.com/go/storage"
	"github.com/flarco/g"
	"github.com/samber/lo"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/stretchr/testify/assert"
	"google.golang.org/api/option"
)

// objectStore is a minimal bucket for the list and delete requests of S3 and GCS
type objectStore struct {
	mu   sync.Mutex
	keys map[string]bool
}

func newObjectStore(keys ...string) *objectStore {
	return &objectStore{keys: lo.SliceToMap(keys, func(k string) (string, bool) { return k, true })}
}

func (o *objectStore) list(prefix string) (keys []string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for key := range o.keys {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return
}

func (o *objectStore) remove(key string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.keys, key)
}

func (o *objectStore) serveS3(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		fmt.Fprint(w, `<ListBucketResult><IsTruncated>false</IsTruncated>`)
		for _, key := range o.list(r.URL.Query().Get("prefix")) {
			fmt.Fprintf(w, `<Contents><Key>%s</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified><Size>1</Size></Contents>`, key)
		}
		fmt.Fprint(w, `</ListBucketResult>`)
		return
	}

	var req struct {
		Objects []struct{ Key string } `xml:"Object"`
	}
	if err := xml.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Objects) > 1000 {
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `<Error><Code>MalformedXML</Code></Error>`)
		return
	}
	for _, obj := range req.Objects {
		o.remove(obj.Key)
	}
	fmt.Fprint(w, `<DeleteResult></DeleteResult>`)
}

func (o *objectStore) serveGCS(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodDelete {
		_, key, _ := strings.Cut(r.URL.EscapedPath(), "/o/")
		key, _ = url.PathUnescape(key)
		o.remove(key)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	items := lo.Map(o.list(r.URL.Query().Get("prefix")), func(key string, _ int) map[string]any {
		return g.M("name", key, "size", "1", "timeCreated", "2026-01-01T00:00:00Z", "updated", "2026-01-01T00:00:00Z")
	})
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprint(w, g.Marshal(g.M("kind", "storage#objects", "items", items)))
}

func newObjectStoreClient(t *testing.T, fsType dbio.Type, store *objectStore) FileSysClient {
	switch fsType {
	case dbio.TypeFileS3:
		srv := httptest.NewServer(http.HandlerFunc(store.serveS3))
		t.Cleanup(srv.Close)
		fs, err := NewFileSysClient(fsType, "bucket=bucket", "region=us-east-1",
			"access_key_id=EXAMPLEACCESSKEY", "secret_access_key=not-a-real-secret", "endpoint="+srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		return fs
	default:
		srv := httptest.NewServer(http.HandlerFunc(store.serveGCS))
		t.Cleanup(srv.Close)
		client, err := gcstorage.NewClient(context.Background(), option.WithEndpoint(srv.URL), option.WithoutAuthentication())
		if err != nil {
			t.Fatal(err)
		}
		fs := &GoogleFileSysClient{client: client, bucket: "bucket"}
		fs.fsType = dbio.TypeFileGoogle
		fs.BaseFileSysClient.context = g.NewContext(context.Background())
		return fs
	}
}

func TestDeleteOnlyTargetPath(t *testing.T) {
	keys := []string{"orders", "orders/1.csv", "orders/2026/2.csv", "orders.csv", "orders.csv.bak", "orders_archive/1.csv"}

	for _, fsType := range []dbio.Type{dbio.TypeFileS3, dbio.TypeFileGoogle} {
		for path, remaining := range map[string][]string{
			"orders":         {"orders.csv", "orders.csv.bak", "orders_archive/1.csv"},
			"orders/":        {"orders", "orders.csv", "orders.csv.bak", "orders_archive/1.csv"},
			"orders.csv":     {"orders", "orders.csv.bak", "orders/1.csv", "orders/2026/2.csv", "orders_archive/1.csv"},
			"orders/*/2.csv": {"orders", "orders.csv", "orders.csv.bak", "orders/1.csv", "orders_archive/1.csv"},
		} {
			t.Run(g.F("%s %s", fsType, path), func(t *testing.T) {
				store := newObjectStore(keys...)
				fs := newObjectStoreClient(t, fsType, store)

				assert.NoError(t, Delete(fs, fs.Prefix("/")+path))
				assert.Equal(t, remaining, store.list(""))
			})
		}
	}
}

func TestDeleteS3MoreThan1000Files(t *testing.T) {
	store := newObjectStore(lo.Times(2500, func(i int) string { return g.F("orders/%d.csv", i) })...)
	fs := newObjectStoreClient(t, dbio.TypeFileS3, store)

	assert.NoError(t, Delete(fs, "s3://bucket/orders"))
	assert.Empty(t, store.list(""))
}
