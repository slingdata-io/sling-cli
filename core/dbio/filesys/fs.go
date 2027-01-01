package filesys

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/gobwas/glob"
	"github.com/samber/lo"
	"github.com/slingdata-io/sling-cli/core/dbio"

	"github.com/slingdata-io/sling-cli/core/dbio/iop"

	"github.com/dustin/go-humanize"
	"github.com/slingdata-io/sling-cli/core/env"

	"github.com/flarco/g"
	"github.com/flarco/g/net"
	"github.com/spf13/cast"
)

var recursiveLimit = cast.ToInt(os.Getenv("SLING_RECURSIVE_LIMIT"))

// FileSysClient is a client to a file systems
// such as local, s3, hdfs, azure storage, google cloud storage
type FileSysClient interface {
	Self() FileSysClient
	Init(ctx context.Context) (err error)
	Close() (err error)
	Client() *BaseFileSysClient
	Context() (context *g.Context)
	FsType() dbio.Type
	GetReader(path string) (reader io.Reader, err error)
	GetReaders(paths ...string) (readers []io.Reader, err error)
	GetDatastream(path string, cfg ...iop.FileStreamConfig) (ds *iop.Datastream, err error)
	GetWriter(path string) (writer io.Writer, err error)
	Buckets() (paths []string, err error)
	List(path string) (paths FileNodes, err error)
	ListRecursive(path string) (paths FileNodes, err error)
	Write(path string, reader io.Reader) (bw int64, err error)
	Prefix(suffix ...string) string
	ReadDataflow(url string, cfg ...iop.FileStreamConfig) (df *iop.Dataflow, err error)
	WriteDataflowReady(df *iop.Dataflow, url string, fileReadyChn chan FileReady, sc iop.StreamConfig) (bw int64, err error)
	GetProp(key string, keys ...string) (val string)
	SetProp(key string, val string)
	Props() map[string]string
	MkdirAll(path string) (err error)
	GetPath(uri string) (path string, err error)
	Query(uri, sql string) (data iop.Dataset, err error)

	delete(path string) (err error)
	setDf(df *iop.Dataflow)
}

// NewFileSysClient create a file system client
// such as local, s3, azure storage, google cloud storage
// props are provided as `"Prop1=Value1", "Prop2=Value2", ...`
func NewFileSysClient(fst dbio.Type, props ...string) (fsClient FileSysClient, err error) {
	return NewFileSysClientContext(context.Background(), fst, props...)
}

// NewFileSysClientContext create a file system client with context
// such as local, s3, azure storage, google cloud storage
// props are provided as `"Prop1=Value1", "Prop2=Value2", ...`
func NewFileSysClientContext(ctx context.Context, fst dbio.Type, props ...string) (fsClient FileSysClient, err error) {
	concurrencyLimit := runtime.NumCPU()
	if os.Getenv("CONCURRENCY_LIMIT") != "" {
		concurrencyLimit = cast.ToInt(os.Getenv("CONCURRENCY_LIMIT"))
	}

	switch fst {
	case dbio.TypeFileLocal:
		fsClient = &LocalFileSysClient{}
		concurrencyLimit = 20
	case dbio.TypeFileS3:
		fsClient = &S3FileSysClient{}
		//fsClient = &S3cFileSysClient{}
		//fsClient.Client().fsType = S3cFileSys
	case dbio.TypeFileFtp:
		fsClient = &FtpFileSysClient{}
		concurrencyLimit = 1 // can only write 1 file at a time
	case dbio.TypeFileSftp:
		fsClient = &SftpFileSysClient{}
	// case HDFSFileSys:
	// 	fsClient = fsClient
	case dbio.TypeFileAzure:
		fsClient = &AzureFileSysClient{}
	case dbio.TypeFileAzureABFS:
		fsClient = &ABFSFileSysClient{}
	case dbio.TypeFileGoogle:
		fsClient = &GoogleFileSysClient{}
	case dbio.TypeFileGoogleDrive:
		fsClient = &GoogleDriveFileSysClient{}
	case dbio.TypeFileHTTP:
		fsClient = &HTTPFileSysClient{}
	case dbio.TypeFileDatabricksVolume:
		fsClient = &DatabricksVolumeFileSysClient{}
	default:
		err = g.Error("Unrecognized File System")
		return
	}

	fsClient.Client().fsType = fst
	fsClient.Client().context = g.NewContext(ctx)

	// set properties
	for k, v := range g.KVArrToMap(props...) {
		fsClient.SetProp(k, v)
	}

	if fsClient.GetProp("CONCURRENCY_LIMIT") != "" {
		concurrencyLimit = cast.ToInt(fsClient.GetProp("CONCURRENCY_LIMIT"))
	}

	for k, v := range env.Vars() {
		if fsClient.GetProp(k) == "" {
			fsClient.SetProp(k, v)
		}
	}

	// Init Limit
	err = fsClient.Init(ctx)
	if err != nil {
		err = g.Error(err, "Error initiating File Sys Client")
	}
	fsClient.Context().SetConcurrencyLimit(concurrencyLimit)
	fsClient.SetProp("sling_conn_id", g.RandSuffix(g.F("conn-%s-", fst), 3))

	if !cast.ToBool(fsClient.GetProp("silent")) {
		g.Debug(`opened "%s" connection (%s)`, fst, fsClient.GetProp("sling_conn_id"))
	}

	return
}

// NewFileSysClientFromURL returns the proper fs client for the given path
// props are provided as `"Prop1=Value1", "Prop2=Value2", ...`
func NewFileSysClientFromURL(url string, props ...string) (fsClient FileSysClient, err error) {
	return NewFileSysClientFromURLContext(context.Background(), url, props...)
}

// NewFileSysClientFromURLContext returns the proper fs client for the given path with context
// props are provided as `"Prop1=Value1", "Prop2=Value2", ...`
func NewFileSysClientFromURLContext(ctx context.Context, url string, props ...string) (fsClient FileSysClient, err error) {
	switch {
	case strings.HasPrefix(url, "s3://"):
		props = append(props, "URL="+url)
		return NewFileSysClientContext(ctx, dbio.TypeFileS3, props...)
	case strings.HasPrefix(url, "ftp://"):
		props = append(props, "URL="+url)
		return NewFileSysClientContext(ctx, dbio.TypeFileFtp, props...)
	case strings.HasPrefix(url, "sftp://"):
		props = append(props, "URL="+url)
		return NewFileSysClientContext(ctx, dbio.TypeFileSftp, props...)
	case strings.HasPrefix(url, "gs://"):
		props = append(props, "URL="+url)
		return NewFileSysClientContext(ctx, dbio.TypeFileGoogle, props...)
	case strings.HasPrefix(url, "gdrive://"):
		props = append(props, "URL="+url)
		return NewFileSysClientContext(ctx, dbio.TypeFileGoogleDrive, props...)
	case strings.HasPrefix(url, "abfs://") || strings.HasPrefix(url, "abfss://"):
		return NewFileSysClientContext(ctx, dbio.TypeFileAzureABFS, props...)
	case strings.Contains(url, ".dfs.core.windows.net"), strings.Contains(url, ".dfs.fabric.microsoft.com"):
		return NewFileSysClientContext(ctx, dbio.TypeFileAzureABFS, props...)
	case strings.Contains(url, ".blob.core.windows.net") || strings.HasPrefix(url, "azure://"):
		return NewFileSysClientContext(ctx, dbio.TypeFileAzure, props...)
	case strings.HasPrefix(url, "http://") || strings.HasPrefix(url, "https://"):
		props = append(props, "URL="+url)
		return NewFileSysClientContext(ctx, dbio.TypeFileHTTP, props...)
	case strings.HasPrefix(url, "databricks-volume://"), strings.HasPrefix(url, "databricks://Volumes/"):
		props = append(props, "URL="+url)
		return NewFileSysClientContext(ctx, dbio.TypeFileDatabricksVolume, props...)
	case strings.HasPrefix(url, "file://"):
		props = append(props, g.F("concurrencyLimit=%d", 20))
		return NewFileSysClientContext(ctx, dbio.TypeFileLocal, props...)
	case strings.Contains(url, "://"):
		err = g.Error("Unable to determine FileSysClient for " + url)
		return
	default:
		props = append(props, g.F("concurrencyLimit=%d", 20))
		return NewFileSysClientContext(ctx, dbio.TypeFileLocal, props...)
	}
}

// PeekFileType peeks into the file to try determine the file type
// CSV is the default
func PeekFileType(reader io.Reader) (ft dbio.FileType, reader2 io.Reader, err error) {

	data, reader2, err := g.Peek(reader, 0)
	if err != nil {
		err = g.Error(err, "could not peek file")
		return
	}

	peekStr := strings.TrimSpace(string(data))
	if strings.HasPrefix(peekStr, "[") || strings.HasPrefix(peekStr, "{") {
		ft = dbio.FileTypeJson
	} else if strings.HasPrefix(peekStr, "<") {
		ft = dbio.FileTypeXml
	} else {
		ft = dbio.FileTypeCsv
	}

	return
}

func makePathSuffix(key string) string {
	if !strings.Contains(key, "*") && !strings.Contains(key, "?") {
		return "*"
	}
	return strings.TrimPrefix(key, GetDeepestParent(key))
}

func NormalizeURI(fs FileSysClient, uri string) string {
	switch fs.FsType() {
	case dbio.TypeFileLocal:
		// to handle windows path style
		uri = strings.ReplaceAll(uri, `\`, `/`)

		return fs.Prefix("") + strings.TrimPrefix(uri, fs.Prefix())
	case dbio.TypeFileSftp:
		path := strings.TrimPrefix(uri, fs.FsType().String()+"://")
		u, err := net.NewURL(uri)
		if strings.Contains(uri, "://") && err == nil {
			path = strings.TrimPrefix(uri, u.U.Scheme+"://")
			path = strings.TrimPrefix(path, u.U.User.Username())
			path = strings.TrimPrefix(path, ":")
			password, _ := u.U.User.Password()
			path = strings.TrimPrefix(path, url.QueryEscape(password))
			path = strings.TrimPrefix(path, "@")
			path = strings.TrimPrefix(path, u.U.Host)
			path = strings.TrimPrefix(path, "/")
		}
		return fs.Prefix("/") + path
	case dbio.TypeFileFtp:
		path := strings.TrimPrefix(uri, fs.FsType().String()+"://")
		u, err := net.NewURL(uri)
		if strings.Contains(uri, "://") && err == nil {
			path = strings.TrimPrefix(uri, u.U.Scheme+"://")
			path = strings.TrimPrefix(path, u.U.User.Username())
			path = strings.TrimPrefix(path, ":")
			password, _ := u.U.User.Password()
			path = strings.TrimPrefix(path, url.QueryEscape(password))
			path = strings.TrimPrefix(path, "@")
			path = strings.TrimPrefix(path, u.U.Host)
			path = strings.TrimPrefix(path, "/")
		}
		return fs.Prefix("/") + path
	case dbio.TypeFileAzureABFS, dbio.Type("abfss"):
		if strings.HasPrefix(uri, "abfs") {
			path := strings.TrimPrefix(uri, fs.FsType().String()+"://")
			u, err := net.NewURL(uri)
			if err == nil {
				path = strings.TrimPrefix(uri, u.U.Scheme+"://")
				path = strings.TrimPrefix(path, u.U.User.Username())
				path = strings.TrimPrefix(path, ":")
				password, _ := u.U.User.Password()
				path = strings.TrimPrefix(path, url.QueryEscape(password))
				path = strings.TrimPrefix(path, "@")
				path = strings.TrimPrefix(path, u.U.Host)
				path = strings.TrimPrefix(path, "/")

				// remove parent (lakehouse GUID)
				pathParts := strings.Split(strings.TrimPrefix(u.U.Path, "/"), "/")
				if len(pathParts) > 0 {
					path = strings.TrimPrefix(path, pathParts[0])
					path = strings.TrimPrefix(path, "/")
				}
			}
			return fs.Prefix("/") + path
		}
		return fs.Prefix("/") + strings.TrimLeft(strings.TrimPrefix(uri, fs.Prefix()), "/")
	case dbio.TypeFileDatabricksVolume:
		for _, p := range []string{"databricks-volume://", "databricks://Volumes/"} {
			if strings.HasPrefix(uri, p) {
				return uri
			}
		}
		return fs.Prefix("/") + strings.TrimLeft(strings.TrimPrefix(uri, fs.Prefix()), "/")
	case dbio.TypeFileS3, dbio.TypeFileGoogle:
		// For S3/GCS, if URI already has the scheme prefix (e.g., s3://bucket/path),
		// return it as-is to allow accessing different buckets with the same credentials.
		// This enables multi-bucket access with a single connection.
		scheme := fs.FsType().String() + "://"
		if strings.HasPrefix(uri, scheme) {
			// Ensure there's a trailing slash after the bucket name if no path is specified.
			// This is required for ParseURL to correctly extract an empty path.
			// e.g., "s3://bucket" -> "s3://bucket/"
			if !strings.Contains(strings.TrimPrefix(uri, scheme), "/") {
				return uri + "/"
			}
			return uri
		}
		fallthrough
	default:
		return fs.Prefix("/") + strings.TrimLeft(strings.TrimPrefix(uri, fs.Prefix()), "/")
	}
}

func makeGlob(uri string) (*glob.Glob, error) {
	connType, host, path, err := ParseURLType(uri)
	if err != nil {
		return nil, err
	}
	if !strings.Contains(path, "*") && !strings.Contains(path, "?") {
		return nil, nil
	}

	switch connType {
	case dbio.TypeFileLocal:
		path = strings.TrimPrefix(path, "./")
	case dbio.TypeFileDatabricksVolume:
		path = stripDatabricksVolumePrefix(host, path)
	case dbio.TypeFileAzure:
		pathContainer := strings.Split(path, "/")[0]
		path = strings.TrimPrefix(path, pathContainer+"/") // remove container
	case dbio.TypeFileAzureABFS:
		pathArr := strings.Split(path, "/")
		pathWorkspace := pathArr[0]
		pathParent := pathArr[1] + "/Files"
		path = strings.TrimPrefix(path, pathWorkspace+"/") // remove workspace
		path = strings.TrimPrefix(path, pathParent+"/")    // remove parent
	}

	gc, err := glob.Compile(path)
	if err != nil {
		return nil, err
	}
	return &gc, nil
}

// ParseURL parses a URL
func ParseURL(uri string) (host, path string, err error) {
	_, host, path, err = ParseURLType(uri)
	path = strings.TrimRight(path, makePathSuffix(path))
	return
}

func GetDeepestParent(path string) string {
	parts := strings.Split(path, "/")
	parentParts := []string{}
	for i, part := range parts {
		if strings.Contains(part, "*") || strings.Contains(part, "?") {
			break
		} else if i == len(parts)-1 {
			break
		}
		parentParts = append(parentParts, part)
	}
	if len(parentParts) > 0 && len(parentParts) < len(parts) {
		parentParts = append(parentParts, "") // suffix is "/"
	}
	return strings.Join(parentParts, "/")
}

func GetDeepestPartitionParent(path string) string {
	parts := strings.Split(path, "/")
	parentParts := []string{}
	for i, part := range parts {
		if strings.Contains(part, "*") || strings.Contains(part, "?") {
			break
		} else if len(iop.ExtractPartitionFields(part)) > 0 {
			break
		} else if len(iop.ExtractISO8601DateFields(part)) > 0 {
			break
		} else if i == len(parts)-1 {
			break
		}
		parentParts = append(parentParts, part)
	}
	if len(parentParts) > 0 && len(parentParts) < len(parts) {
		parentParts = append(parentParts, "") // suffix is "/"
	}
	return strings.Join(parentParts, "/")
}

////////////////////// BASE

// BaseFileSysClient is the base file system type.
type BaseFileSysClient struct {
	FileSysClient
	properties map[string]string
	instance   *FileSysClient
	context    *g.Context
	fsType     dbio.Type
	df         *iop.Dataflow
}

// Context provides a pointer to context
func (fs *BaseFileSysClient) Context() (context *g.Context) {
	return fs.context
}

// Client provides a pointer to itself
func (fs *BaseFileSysClient) Client() *BaseFileSysClient {
	return fs
}

// Close closes the client
func (fs *BaseFileSysClient) Close() error {
	return nil
}

// setDf sets the dataflow
func (fs *BaseFileSysClient) setDf(df *iop.Dataflow) {
	fs.df = df
}

// Instance returns the respective connection Instance
// This is useful to refer back to a subclass method
// from the superclass level. (Aka overloading)
func (fs *BaseFileSysClient) Self() FileSysClient {
	return *fs.instance
}

// FsType return the type of the client
func (fs *BaseFileSysClient) FsType() dbio.Type {
	return fs.fsType
}

// Buckets returns the buckets found in the account
func (fs *BaseFileSysClient) Buckets() (paths []string, err error) {
	return
}

// Prefix returns the url prefix
func (fs *BaseFileSysClient) Prefix(suffix ...string) string {
	return fs.Self().Prefix(suffix...)
}

// Query queries the file system via duckdb
func (fs *BaseFileSysClient) Query(uri, sql string) (data iop.Dataset, err error) {
	props := g.MapToKVArr(map[string]string{"fs_props": g.Marshal(fs.Props())})
	duck := iop.NewDuckDb(fs.context.Ctx, props...)
	duck.AddExtension("iceberg")
	duck.AddExtension("delta")

	_ = duck.PrepareFsSecretAndURI(uri)

	data, err = duck.Query(sql)
	if err != nil {
		return data, g.Error(err, "could not query duckdb")
	}

	return
}

// GetProp returns the value of a property
func (fs *BaseFileSysClient) GetProp(key string, keys ...string) string {
	fs.context.Mux.Lock()
	val := fs.properties[strings.ToLower(key)]
	for _, key := range keys {
		if val != "" {
			break
		}
		val = fs.properties[strings.ToLower(key)]
	}
	fs.context.Mux.Unlock()
	return val
}

// SetProp sets the value of a property
func (fs *BaseFileSysClient) SetProp(key string, val string) {
	fs.context.Mux.Lock()
	if fs.properties == nil {
		fs.properties = map[string]string{}
	}
	fs.properties[strings.ToLower(key)] = val
	fs.context.Mux.Unlock()
}

// Props returns a copy of the properties map
func (fs *BaseFileSysClient) Props() map[string]string {
	m := map[string]string{}
	fs.context.Mux.Lock()
	for k, v := range fs.properties {
		m[k] = v
	}
	fs.context.Mux.Unlock()
	return m
}

func (fs *BaseFileSysClient) GetRefTs() time.Time {
	var ts time.Time
	if val := fs.GetProp("SLING_FS_TIMESTAMP"); val != "" {
		if valInt := cast.ToInt64(val); valInt > 0 {
			ts = time.Unix(valInt, 0)
		} else {
			ts = cast.ToTime(val)
		}
		if gte := os.Getenv("SLING_GREATER_THAN_EQUAL"); gte != "" && cast.ToBool(gte) && !ts.IsZero() {
			ts = ts.Add(-1 * time.Millisecond)
		}
	}
	return ts
}

// GetDatastream return a datastream for the given path
func (fs *BaseFileSysClient) GetDatastream(uri string, cfg ...iop.FileStreamConfig) (ds *iop.Datastream, err error) {
	Cfg := iop.FileStreamConfig{} // infinite
	if len(cfg) > 0 {
		Cfg = cfg[0]
	}

	ds = iop.NewDatastreamContext(fs.Context().Ctx, nil)
	ds.SafeInference = true
	ds.SchemaOnly = Cfg.SchemaOnly
	ds.SetMetadata(fs.GetProp("METADATA"))
	ds.Metadata.StreamURL.Value = uri
	ds.SetConfig(fs.Props())
	ds.Sp.Config.Select = Cfg.Select

	if Cfg.Format == dbio.FileTypeNone {
		Cfg.Format = InferFileFormat(uri)
	}

	go func() {
		// recover from panic
		defer func() {
			if r := recover(); r != nil {
				err := g.Error("panic occurred! %#v\n%s", r, string(debug.Stack()))
				ds.Context.CaptureErr(err)
			}
		}()

		// manage concurrency
		defer fs.Context().Wg.Read.Done()
		fs.Context().Wg.Read.Add()

		g.Debug("reading datastream from %s [format=%s]", uri, Cfg.Format)

		// no reader needed for iceberg, delta, duckdb will handle it
		if Cfg.ShouldUseDuckDB() {
			Cfg.Props = map[string]string{"fs_props": g.Marshal(fs.Props())}
			switch Cfg.Format {
			case dbio.FileTypeIceberg:
				err = ds.ConsumeIcebergReader(uri, Cfg)
			case dbio.FileTypeDelta:
				err = ds.ConsumeDeltaReader(uri, Cfg)
			case dbio.FileTypeParquet:
				err = ds.ConsumeParquetReaderDuckDb(uri, Cfg)
			case dbio.FileTypeCsv:
				err = ds.ConsumeCsvReaderDuckDb(uri, Cfg)
			}

			if err != nil {
				ds.Context.CaptureErr(g.Error(err, "Error consuming reader for %s", uri))
			}
			return
		}

		reader, err := fs.Self().GetReader(uri)
		if err != nil {
			ds.Context.CaptureErr(g.Error(err, "error getting reader"))
			return
		}

		// Wait for reader to start reading or err
		for {
			// Try peeking
			if b := bufio.NewReader(reader).Size(); b > 0 {
				break
			}

			if fs.Context().Err() != nil {
				// has errorred
				return
			}
			time.Sleep(50 * time.Millisecond)
		}

		switch Cfg.Format {
		case dbio.FileTypeJson, dbio.FileTypeGeojson:
			err = ds.ConsumeJsonReader(reader)
		case dbio.FileTypeXml:
			err = ds.ConsumeXmlReader(reader)
		case dbio.FileTypeParquet:
			err = ds.ConsumeParquetReader(reader)
		case dbio.FileTypeArrow:
			err = ds.ConsumeArrowReader(reader)
		case dbio.FileTypeAvro:
			err = ds.ConsumeAvroReader(reader)
		case dbio.FileTypeSAS:
			err = ds.ConsumeSASReader(reader)
		case dbio.FileTypeExcel:
			err = ds.ConsumeExcelReader(reader, fs.properties)
		case dbio.FileTypeCsv:
			err = ds.ConsumeCsvReader(reader)
		default:
			g.Warn("GetDatastream | File Format not recognized: %s. Using CSV parsing", Cfg.Format)
			err = ds.ConsumeCsvReader(reader)
		}

		if err != nil {
			ds.Context.CaptureErr(g.Error(err, "Error consuming reader for %s", uri))
		}

	}()

	return ds, err
}

// ReadDataflow read
func (fs *BaseFileSysClient) ReadDataflow(url string, cfg ...iop.FileStreamConfig) (df *iop.Dataflow, err error) {
	Cfg := iop.FileStreamConfig{} // infinite
	if len(cfg) > 0 {
		Cfg = cfg[0]
	}

	if Cfg.Format == dbio.FileTypeNone {
		Cfg.Format = dbio.FileType(strings.ToLower(cast.ToString(fs.GetProp("FORMAT"))))
		if Cfg.Format == dbio.FileTypeNone {
			Cfg.Format = InferFileFormat(url, dbio.FileTypeNone)
		}
	}

	if strings.HasSuffix(strings.ToLower(url), ".zip") {
		localFs, err := NewFileSysClient(dbio.TypeFileLocal, g.MapToKVArr(fs.Props())...)
		if err != nil {
			return df, g.Error(err, "could not initialize localFs")
		}

		reader, err := fs.Self().GetReader(url)
		if err != nil {
			return df, g.Error(err, "could not get zip reader")
		}

		folderPath := path.Join(env.GetTempFolder(), "sling_temp_")

		zipPath := folderPath + ".zip"
		_, err = localFs.Write(zipPath, reader)
		if err != nil {
			return df, g.Error(err, "could not write to "+zipPath)
		}

		nodeMaps, err := iop.Unzip(zipPath, folderPath)
		if err != nil {
			return df, g.Error(err, "Error unzipping")
		}
		// delete zip file
		Delete(localFs, zipPath)

		nodes := NewFileNodes(nodeMaps)
		df, err = GetDataflow(localFs.Self(), nodes, Cfg)
		if err != nil {
			return df, g.Error(err, "Error making dataflow")
		}

		// delete unzipped folder when done
		df.Defer(func() { Delete(localFs, folderPath) })

		return df, nil
	}

	nodes, err := ListFileNodes(fs.Self(), url, Cfg)
	if err != nil {
		return df, err
	}

	if Cfg.Format == dbio.FileTypeNone {
		Cfg.Format = nodes.InferFormat()
	}

	if g.In(Cfg.Format, dbio.FileTypeParquet) && env.UseDuckDbCompute() {
		// if g.In(fs.FsType(), dbio.TypeFileLocal, dbio.TypeFileS3, dbio.TypeFileAzure) {
		// azure read gives issues...
		if g.In(fs.FsType(), dbio.TypeFileLocal) {
			// duckdb read natively
			df, err = GetDataflowViaDuckDB(fs.Self(), url, nodes, Cfg)
		} else {
			// match the error of the other paths, so callers can no-op (incremental with no new files)
			if len(nodes.Files()) == 0 {
				return df, g.Error("Provided 0 files for: %#v", nodes)
			}

			localRoot := path.Join(env.GetTempFolder(), g.NewTsID("duck.temp"))

			// copy to local first
			_, localNodes, err := CopyFromRemoteNodes(fs.Self(), url, nodes, localRoot)
			if err != nil {
				return nil, g.Error(err, "could not copy files locally to use duckdb compute")
			}

			localFs, _ := NewFileSysClientContext(fs.context.Ctx, dbio.TypeFileLocal, g.MapToKVArr(fs.properties)...)
			Cfg.SetProp("working_dir", localRoot) // for duckdb working dir
			df, err = GetDataflowViaDuckDB(localFs, url, localNodes, Cfg)
			if err != nil {
				err = g.Error(err, "error getting dataflow")
				return df, err
			}

			df.Defer(func() { env.RemoveAllLocalTempFile(localRoot) })

			return df, err
		}
	} else {
		df, err = GetDataflow(fs.Self(), nodes, Cfg)
	}
	if err != nil {
		err = g.Error(err, "error getting dataflow")
		return
	}

	df.FsURL = url
	return
}

// GetFirstDatePartURI determines the first part for the URI mask provided
func GetFirstDatePartURI(fs FileSysClient, mask string) (uri string, err error) {
	// remove * or ?
	mask = GetDeepestParent(mask)

	// to determine the matching number of parts in the uri
	origURIParts := len(iop.ExtractPartitionFields(mask)) + len(iop.ExtractISO8601DateFields(mask))

	// determine uri if it has part fields, find first parent folder
	uri = mask
	if origURIParts > 0 {
		// determine deepest partition parent (remove part fields)
		parent := GetDeepestPartitionParent(mask)
		if parent == "" {
			return uri, g.Error("could not get deepest parent for: %s", uri)
		}

		// list and get first folder
	reEval:
		nodes, err := fs.List(parent)
		if err != nil {
			return uri, g.Error(err, "could not list parent path: %s", parent)
		} else if len(nodes.Folders()) == 0 {
			return uri, g.Error("did not find any folders in parent path: %s", parent)
		}

		// get first folder, ev
		uri = nodes.Folders()[0].URI
		if uri == parent {
			return uri, g.Error("did not find any child folders in parent path: %s", parent)
		}

		// the number of parts need to match
		if !iop.MatchedPartitionMask(mask, uri) {
			parent = strings.TrimRight(uri, "/") + "/" // go deeper
			goto reEval                                // re-evaluate so uri matches mask
		}
	}

	return uri, nil
}

// WriteDataflow writes a dataflow to a file sys.
func WriteDataflow(fs FileSysClient, df *iop.Dataflow, url string) (bw int64, err error) {

	// if ignore_existing is specified, check if files exists.
	// if exists, then don't delete / overwrite
	if cast.ToBool(fs.GetProp("ignore_existing")) {
		paths, err := fs.List(url)
		if err != nil {
			if g.IsDebug() {
				g.Warn("could not list path %s\n%s", url, err.Error())
			}
			err = nil
		}

		if len(paths) > 0 {
			g.Debug("not writing since file/folder exists at %s (ignore_existing=true)", url)

			// close datastreams
			for _, ds := range df.Streams {
				ds.Close()
			}
			df.Close() // close dataflow
			return 0, nil
		}
	}

	fileReadyChn := make(chan FileReady, 10000)

	g.Trace("writing dataflow to %s", url)
	go func() {
		for range fileReadyChn {
			// do nothing, wait for completion
		}
	}()

	sp := iop.NewStreamProcessor()
	sp.SetConfig(fs.Client().Props())

	return fs.Self().WriteDataflowReady(df, url, fileReadyChn, sp.Config)
}

// GetReaders returns one or more readers from specified paths in specified FileSysClient
func (fs *BaseFileSysClient) GetReaders(paths ...string) (readers []io.Reader, err error) {
	if len(paths) == 0 {
		err = g.Error("Provided 0 files for: %#v", paths)
		return
	}

	for _, path := range paths {
		reader, err := fs.Self().GetReader(path)
		if err != nil {
			return nil, g.Error(err, "Unable to process "+path)
		}
		readers = append(readers, reader)
	}

	return readers, nil
}

type FileReady struct {
	Columns iop.Columns
	Node    FileNode
	BytesW  int64
	BatchID string
}

// WriteDataflowReady writes to a file sys and notifies the fileReady chan.
func (fs *BaseFileSysClient) WriteDataflowReady(df *iop.Dataflow, url string, fileReadyChn chan FileReady, sc iop.StreamConfig) (bw int64, err error) {
	fsClient := fs.Self()
	defer close(fileReadyChn)

	useBufferedStream := cast.ToBool(fs.GetProp("USE_BUFFERED_STREAM"))
	concurrency := cast.ToInt(fs.GetProp("CONCURRENCY"))
	fileExt := cast.ToString(fs.GetProp("FILE_EXTENSION"))

	// use provided config or get from dataflow
	if sc.Format == dbio.FileTypeNone {
		if val := fs.GetProp("FORMAT"); val != "" {
			sc.Format = dbio.FileType(strings.ToLower(val))
		}
		if sc.Format == dbio.FileTypeNone {
			sc.Format = InferFileFormat(url)
		}
	}
	if val := fs.GetProp("COMPRESSION"); val != "" && sc.Compression == iop.NoneCompressorType {
		sc.Compression = iop.CompressorType(strings.ToLower(val))
	}
	if val := fs.GetProp("FILE_MAX_ROWS"); val != "" && sc.FileMaxRows == 0 {
		sc.FileMaxRows = cast.ToInt64(val)
	}
	if val := fs.GetProp("FILE_MAX_BYTES"); val != "" && sc.FileMaxBytes == 0 {
		sc.FileMaxBytes = cast.ToInt64(val)
	}

	// set default concurrency
	// let's set 7 as a safe limit
	if concurrency == 0 {
		concurrency = 7
	}

	// concurrency should not be higher than number of CPUs
	if concurrency > runtime.NumCPU() {
		concurrency = runtime.NumCPU()
	}

	url = strings.TrimSuffix(NormalizeURI(fs, url), "/")

	singleFile := sc.FileMaxRows == 0 && sc.FileMaxBytes == 0

	// parse file partitioning notation (*), determine single-file vs folder mode
	parts := strings.Split(url, "/")
	if lastPart := parts[len(parts)-1]; strings.HasPrefix(lastPart, "*") {
		singleFile = false
		// set partition file defaults
		sc.FileMaxRows = lo.Ternary(sc.FileMaxRows == 0, 100000, sc.FileMaxRows)
		sc.FileMaxBytes = lo.Ternary(sc.FileMaxBytes == 0, 50000000, sc.FileMaxBytes)
		if suffix := strings.TrimPrefix(lastPart, "*"); suffix != "" {
			fileExt = suffix
		}
		url = strings.TrimSuffix(url, "/"+lastPart)
	}

	// adjust fileBytesLimit due to compression
	if g.In(iop.CompressorType(sc.Compression), iop.GzipCompressorType, iop.ZStandardCompressorType, iop.SnappyCompressorType) && sc.Format != dbio.FileTypeParquet {
		sc.FileMaxBytes = sc.FileMaxBytes * 6 // compressed, multiply, parquet would be compressed already
	}

	processStream := func(ds *iop.Datastream, partURL string) {
		defer df.Context.Wg.Read.Done()
		localCtx := g.NewContext(ds.Context.Ctx, concurrency)

		writePart := func(reader io.Reader, batchR *iop.BatchReader, partURL string) {
			defer localCtx.Wg.Read.Done()

			bw0, err := fsClient.Write(partURL, reader)
			bID := lo.Ternary(batchR.Batch != nil, batchR.Batch.ID(), "")
			node := FileNode{URI: partURL, Size: cast.ToUint64(bw0)}
			fileReadyChn <- FileReady{batchR.Columns, node, bw0, bID}

			if err != nil {
				g.LogError(err)
				df.Context.CaptureErr(g.Error(err))
				ds.Context.CaptureErr(g.Error(err))
				io.Copy(io.Discard, reader) // flush it out so it can close
			}
			g.Trace("wrote %s [%d rows] to %s", humanize.Bytes(cast.ToUint64(bw0)), batchR.Counter, partURL)
			bw += bw0
			df.AddEgressBytes(uint64(bw0))
		}

		// pre-add to WG to not hold next reader in memory while waiting
		localCtx.Wg.Read.Add()
		fileCount := 0

		processReader := func(batchR *iop.BatchReader) error {
			fileCount++
			fileSuffix := lo.Ternary(fileExt == "", sc.Format.Ext(), fileExt)
			subPartURL := fmt.Sprintf("%s.%04d%s", partURL, fileCount, fileSuffix)
			if singleFile {
				subPartURL = partURL
				for _, comp := range []iop.CompressorType{
					iop.GzipCompressorType,
					iop.SnappyCompressorType,
					iop.ZStandardCompressorType,
				} {
					compressor := iop.NewCompressor(comp)
					if strings.HasSuffix(subPartURL, compressor.Suffix()) {
						sc.Compression = comp
						subPartURL = strings.TrimSuffix(subPartURL, compressor.Suffix())
						break
					}
				}
			}

			compressor := iop.NewCompressor(sc.Compression)
			if sc.Format == dbio.FileTypeParquet {
				compressor = iop.NewCompressor("none") // compression is done internally
			} else {
				subPartURL = subPartURL + compressor.Suffix()
			}

			g.Trace("writing stream to " + subPartURL)
			go writePart(compressor.Compress(batchR.Reader), batchR, subPartURL)
			localCtx.Wg.Read.Add()
			// localCtx.MemBasedLimit(98) // wait until memory is lower than 90%

			return df.Err()
		}

		switch sc.Format {
		case dbio.FileTypeJson:
			for reader := range ds.NewJsonReaderChnl(sc) {
				err := processReader(&iop.BatchReader{Columns: ds.Columns, Reader: reader, Counter: -1, Batch: ds.CurrentBatch})
				if err != nil {
					break
				}
			}
		case dbio.FileTypeGeojson:
			// Use special GeoJSON reader that extracts JSON from single column
			for reader := range ds.NewGeojsonReaderChnl(sc) {
				err := processReader(&iop.BatchReader{Columns: ds.Columns, Reader: reader, Counter: -1, Batch: ds.CurrentBatch})
				if err != nil {
					break
				}
			}
		case dbio.FileTypeJsonLines:
			for reader := range ds.NewJsonLinesReaderChnl(sc) {
				err := processReader(&iop.BatchReader{Columns: ds.Columns, Reader: reader, Counter: -1, Batch: ds.CurrentBatch})
				if err != nil {
					break
				}
			}
		case dbio.FileTypeParquet:
			for reader := range ds.NewParquetArrowReaderChnl(sc) {
				err := processReader(reader)
				if err != nil {
					break
				}
			}
		case dbio.FileTypeArrow:
			for reader := range ds.NewArrowReaderChnl(sc) {
				err := processReader(reader)
				if err != nil {
					break
				}
			}
		case dbio.FileTypeExcel:
			for reader := range ds.NewExcelReaderChnl(sc) {
				err := processReader(reader)
				if err != nil {
					break
				}
			}
		case dbio.FileTypeCsv:
			if useBufferedStream {
				// faster, but dangerous. Holds data in memory
				for reader := range ds.NewCsvBufferReaderChnl(sc) {
					err := processReader(&iop.BatchReader{Columns: ds.Columns, Reader: reader, Counter: -1, Batch: ds.CurrentBatch})
					if err != nil {
						break
					}
				}
			} else {
				// slower! but safer, waits for compression but does not hold data in memory
				for batchR := range ds.NewCsvReaderChnl(sc) {
					err := processReader(batchR)
					if err != nil {
						break
					}
				}
			}
		default:
			g.Warn("WriteDataflowReady | File Format not recognized: %s", sc.Format)
		}

		ds.Buffer = nil // clear buffer
		if ds.Err() != nil {
			df.Context.CaptureErr(g.Error(ds.Err()))
		}
		localCtx.Wg.Read.Done() // clear that pre-added WG
		localCtx.Wg.Read.Wait()
	}

	if sc.DeleteFile {
		err = Delete(fsClient, url)
		if err != nil {
			err = g.Error(err, "Could not delete url")
			return
		}
	}

	if !singleFile && g.In(fsClient.FsType(), dbio.TypeFileLocal, dbio.TypeFileSftp, dbio.TypeFileFtp, dbio.TypeFileDatabricksVolume) {
		path, err := fsClient.GetPath(url)
		if err != nil {
			return 0, g.Error(err, "Error Parsing url: "+url)
		}

		err = fsClient.MkdirAll(path)
		if err != nil {
			return 0, g.Error(err, "could not create directory")
		}
	}

	// Arrow-native lane: the records go from the record stream straight to the
	// file writer, so no row is built, no merge runs and no DuckDB is involved.
	// The layout, naming, compression and counters match the row path below,
	// which this replaces for these two formats.
	if df.ArrowOnly() && g.In(sc.Format, dbio.FileTypeParquet, dbio.FileTypeArrow) {
		return fs.writeDataflowRecords(df, url, fileReadyChn, sc, singleFile, concurrency, fileExt)
	}

	// set default batch limit
	df.SetBatchLimit(sc.BatchLimit)

	partCnt := 1

	var streamCh chan *iop.Datastream
	if singleFile {
		// merge dataflow streams into one stream
		streamCh = make(chan *iop.Datastream)
		go func() {
			streamCh <- iop.MergeDataflow(df)
			close(streamCh)
		}()
	} else {
		streamCh = df.StreamCh
	}

	// for ds := range df.MakeStreamCh(true) {
	for ds := range streamCh {

		partURL := fmt.Sprintf("%s/part.%02d", url, partCnt)
		if singleFile {
			partURL = url
		}

		g.Debug("writing to %s [fileRowLimit=%d fileBytesLimit=%d compression=%s concurrency=%d useBufferedStream=%v fileFormat=%v singleFile=%v]", partURL, sc.FileMaxRows, sc.FileMaxBytes, sc.Compression, concurrency, useBufferedStream, sc.Format, singleFile)

		df.Context.Wg.Read.Add()
		ds.SetConfig(fs.Props()) // pass options
		go processStream(ds, partURL)
		partCnt++
	}

	df.Context.Wg.Read.Wait()
	if df.Err() != nil {
		err = g.Error(df.Err())
	}

	return
}

// writeDataflowRecords writes an Arrow-only dataflow straight to parquet or
// Arrow IPC files. The records flow from the record stream to the file writer,
// so no row is built, no merge runs and no DuckDB is involved. Part naming,
// partitioning, the compression suffix, the readiness signals and the byte
// counters match the row path in WriteDataflowReady, which this replaces for
// these two formats.
func (fs *BaseFileSysClient) writeDataflowRecords(df *iop.Dataflow, url string, fileReadyChn chan FileReady, sc iop.StreamConfig, singleFile bool, concurrency int, fileExt string) (bw int64, err error) {
	fsClient := fs.Self()

	// set default batch limit
	df.SetBatchLimit(sc.BatchLimit)

	// parts of different streams are written concurrently
	var bwTotal atomic.Int64

	processStream := func(ds *iop.Datastream, partURL string) {
		defer df.Context.Wg.Read.Done()
		localCtx := g.NewContext(ds.Context.Ctx, concurrency)

		writePart := func(reader io.Reader, batchR *iop.BatchReader, partURL string) {
			defer localCtx.Wg.Read.Done()

			bw0, err := fsClient.Write(partURL, reader)
			bID := lo.Ternary(batchR.Batch != nil, batchR.Batch.ID(), "")
			node := FileNode{URI: partURL, Size: cast.ToUint64(bw0)}
			fileReadyChn <- FileReady{batchR.Columns, node, bw0, bID}

			if err != nil {
				g.LogError(err)
				df.Context.CaptureErr(g.Error(err))
				ds.Context.CaptureErr(g.Error(err))
				io.Copy(io.Discard, reader) // flush it out so it can close
			}
			g.Trace("wrote %s [%d rows] to %s", humanize.Bytes(cast.ToUint64(bw0)), batchR.Counter, partURL)
			bwTotal.Add(bw0) // parts of several streams are written concurrently
		}

		// pre-add to WG to not hold next reader in memory while waiting
		localCtx.Wg.Read.Add()
		fileCount := 0

		processReader := func(batchR *iop.BatchReader) error {
			fileCount++
			fileSuffix := lo.Ternary(fileExt == "", sc.Format.Ext(), fileExt)
			subPartURL := fmt.Sprintf("%s.%04d%s", partURL, fileCount, fileSuffix)
			if singleFile {
				subPartURL = partURL
				for _, comp := range []iop.CompressorType{
					iop.GzipCompressorType,
					iop.SnappyCompressorType,
					iop.ZStandardCompressorType,
				} {
					compressor := iop.NewCompressor(comp)
					if strings.HasSuffix(subPartURL, compressor.Suffix()) {
						sc.Compression = comp
						subPartURL = strings.TrimSuffix(subPartURL, compressor.Suffix())
						break
					}
				}
			}

			compressor := iop.NewCompressor(sc.Compression)
			if sc.Format == dbio.FileTypeParquet {
				compressor = iop.NewCompressor("none") // compression is done internally
			} else {
				subPartURL = subPartURL + compressor.Suffix()
			}

			g.Trace("writing stream to " + subPartURL)
			go writePart(compressor.Compress(batchR.Reader), batchR, subPartURL)
			localCtx.Wg.Read.Add()

			return df.Err()
		}

		// each reader is a part: the record channel rolls the file over at
		// sc.FileMaxRows / sc.FileMaxBytes, and reads straight off the records
		newRecordChnl := ds.NewParquetRecordChnl
		if sc.Format == dbio.FileTypeArrow {
			newRecordChnl = ds.NewArrowRecordChnl
		}
		for batchR := range newRecordChnl(sc) {
			if err := processReader(batchR); err != nil {
				break
			}
		}

		ds.Buffer = nil // clear buffer
		if ds.Err() != nil {
			df.Context.CaptureErr(g.Error(ds.Err()))
		}
		localCtx.Wg.Read.Done() // clear that pre-added WG
		localCtx.Wg.Read.Wait()
	}

	if singleFile {
		// single file: funnel every stream into one record stream, the same way
		// the row path funnels them through iop.MergeDataflow
		ds := mergeRecordDataflow(df)
		if ds == nil {
			if e := df.Err(); e != nil {
				return 0, g.Error(e)
			}
			return 0, g.Error("arrow lane: no stream to write to " + url)
		}

		g.Debug("writing to %s [compression=%s concurrency=%d fileFormat=%v singleFile=true]", url, sc.Compression, concurrency, sc.Format)

		df.Context.Wg.Read.Add()
		ds.SetConfig(fs.Props()) // pass options
		go processStream(ds, url)
	} else {
		partCnt := 1
		for ds := range df.StreamCh {
			partURL := fmt.Sprintf("%s/part.%02d", url, partCnt)
			g.Debug("writing to %s [fileRowLimit=%d fileBytesLimit=%d compression=%s concurrency=%d fileFormat=%v singleFile=false]", partURL, sc.FileMaxRows, sc.FileMaxBytes, sc.Compression, concurrency, sc.Format)

			df.Context.Wg.Read.Add()
			ds.SetConfig(fs.Props()) // pass options
			go processStream(ds, partURL)
			partCnt++
		}
	}

	df.Context.Wg.Read.Wait()
	if df.Err() != nil {
		err = g.Error(df.Err())
	}

	bw = bwTotal.Load()
	df.AddEgressBytes(uint64(bw))

	return bw, err
}

// mergeRecordDataflow funnels every record stream of df into one Arrow
// datastream, the same way iop.MergeDataflow funnels the rows, so that a
// single-file target gets one writer. The records are not copied: each is
// retained while the merged stream carries it, and released afterwards.
// Streams are drained in the order they flow out of df.StreamCh.
func mergeRecordDataflow(df *iop.Dataflow) *iop.Datastream {
	first, ok := <-df.StreamCh
	if !ok {
		return nil
	}

	rs0 := first.RecordStream()
	if rs0 == nil {
		return nil
	}

	merged := iop.NewRecordStream(df.Context, rs0.Lane(), rs0.Schema, iop.ArrowLaneBuffer)
	ds := iop.NewDatastreamArrow(df.Context.Ctx, df.Columns, merged)

	go func() {
		var err error
		defer func() { merged.Close(err) }()

		feed := func(s *iop.Datastream) bool {
			srs := s.RecordStream()
			if srs == nil {
				err = g.Error("arrow lane: stream is not an Arrow stream")
				return false
			}
			for {
				rec, ok := srs.Next()
				if !ok {
					break
				}
				rec.Retain() // Push takes this reference
				if e := merged.Push(rec); e != nil {
					rec.Release()
					err = e
					return false
				}
				rec.Release()
			}
			if e := srs.Err(); e != nil {
				err = e
				return false
			}
			s.Buffer = nil // clear buffer
			return true
		}

		if !feed(first) {
			return
		}
		for s := range df.StreamCh {
			if !feed(s) {
				return
			}
		}
	}()

	return ds
}

// Delete deletes the provided path before writing
// with some safeguards so to not accidentally delete some root path
func Delete(fs FileSysClient, uri string) (err error) {
	uri = NormalizeURI(fs, uri)

	host, path, err := ParseURL(uri)
	if err != nil {
		return g.Error(err, "could not parse %s", uri)
	}

	// add some safeguards
	p := strings.TrimPrefix(strings.TrimSuffix(path, "/"), "/")
	pArr := strings.Split(p, "/")

	switch fs.FsType() {
	case dbio.TypeFileS3, dbio.TypeFileGoogle:
		if len(p) == 0 {
			return g.Error("invalid uri / path for overwriting (bucket): %s", uri)
		}
	case dbio.TypeFileAzure:
		if len(p) == 0 {
			return g.Error("invalid uri / path for overwriting (account): %s", uri)
		}
		// container level
		if len(pArr) <= 1 {
			return g.Error("invalid uri / path for overwriting (container): %s", uri)
		}
	case dbio.TypeFileLocal:
		if len(host) == 0 && len(p) == 0 {
			return g.Error("invalid uri / path for overwriting (root): %s", uri)
		}
	case dbio.TypeFileSftp:
		if len(p) == 0 {
			return g.Error("invalid uri / path for overwriting (root): %s", uri)
		}
	case dbio.TypeFileFtp:
		if len(p) == 0 {
			return g.Error("invalid uri / path for overwriting (root): %s", uri)
		}
	case dbio.TypeFileDatabricksVolume:
		if len(pArr) <= 3 {
			return g.Error("invalid uri / path for deleting (volume): %s", uri)
		}
	}

	err = fs.delete(uri)
	if err != nil && !strings.Contains(err.Error(), "exist") {
		if g.IsDebug() {
			g.Warn("could not delete path %s\n%s", uri, err.Error())
		}
		err = nil
	}

	return nil
}

// isWithinPath returns true if the object key is the path itself or is inside of it as
// a folder. Object stores list by prefix, so `orders` also returns `orders_archive/1.csv`.
func isWithinPath(key, path string) bool {
	path = strings.TrimSuffix(path, "/")
	return key == path || strings.HasPrefix(key, path+"/")
}

// GetDataflow returns a dataflow from specified paths in specified FileSysClient
func GetDataflow(fs FileSysClient, nodes FileNodes, cfg iop.FileStreamConfig) (df *iop.Dataflow, err error) {
	if cfg.Format == dbio.FileTypeNone {
		cfg.Format = dbio.FileType(strings.ToLower(cast.ToString(fs.GetProp("FORMAT"))))
	}

	if len(nodes) == 0 {
		err = g.Error("Provided 0 files for: %#v", nodes)
		return
	}

	df = iop.NewDataflowContext(fs.Context().Ctx, cfg.Limit)
	dsCh := make(chan *iop.Datastream)
	fs.setDf(df)

	go func() {
		defer close(dsCh)

		allowMerging := strings.ToLower(os.Getenv("SLING_MERGE_READERS")) != "false" && !cfg.ShouldUseDuckDB()

		pushDatastream := func(ds *iop.Datastream) {
			// JSON-family formats apply `select` upstream in the jsonStream
			skipSelect := g.In(cfg.Format, dbio.FileTypeParquet, dbio.FileTypeIceberg, dbio.FileTypeDelta, dbio.FileTypeJson, dbio.FileTypeJsonLines, dbio.FileTypeGeojson, dbio.FileTypeXml) || cfg.ShouldUseDuckDB()
			if len(cfg.Select) > 1 && !skipSelect {
				cols := iop.NewColumnsFromFields(cfg.Select...)
				fm := ds.Columns.FieldMap(true)
				ds.Columns.DbTypes()
				transf := func(in []interface{}) (out []interface{}) {
					for _, col := range cols {
						if i, ok := fm[strings.ToLower(col.Name)]; ok {
							out = append(out, in[i])
						} else {
							df.Context.CaptureErr(g.Error("column %s not found", col.Name))
						}
					}
					return
				}
				dsCh <- ds.Map(cols, transf)
			} else {
				dsCh <- ds
			}
		}

		if allowMerging && (cfg.Format.IsJson() || isFiletype(dbio.FileTypeJson, nodes.URIs()...) || isFiletype(dbio.FileTypeJsonLines, nodes.URIs()...) || isFiletype(dbio.FileTypeGeojson, nodes.URIs()...)) {
			ds, err := MergeReaders(fs, dbio.FileTypeJson, nodes, cfg)
			if err != nil {
				df.Context.CaptureErr(g.Error(err, "Unable to merge paths at %s", fs.GetProp("url")))
				return
			}

			pushDatastream(ds)
			return // done
		}

		if allowMerging && (cfg.Format == dbio.FileTypeXml || isFiletype(dbio.FileTypeXml, nodes.URIs()...)) {
			ds, err := MergeReaders(fs, dbio.FileTypeXml, nodes, cfg)
			if err != nil {
				df.Context.CaptureErr(g.Error(err, "Unable to merge paths at %s", fs.GetProp("url")))
				return
			}

			pushDatastream(ds)
			return // done
		}

		// csvs
		if allowMerging && (cfg.Format == dbio.FileTypeCsv || isFiletype(dbio.FileTypeCsv, nodes.URIs()...)) {
			ds, err := MergeReaders(fs, dbio.FileTypeCsv, nodes, cfg)
			if err != nil {
				df.Context.CaptureErr(g.Error(err, "Unable to merge paths at %s", fs.GetProp("url")))
				return
			}
			pushDatastream(ds)
			return // done
		}

		for _, node := range nodes {
			uri := node.URI
			if strings.HasSuffix(uri, "/") {
				// allow iceberg/delta tables to be read as directories
				if g.In(cfg.Format, dbio.FileTypeIceberg, dbio.FileTypeDelta) {
					uri = strings.TrimSuffix(uri, "/") // remove trailing slash
				} else {
					g.Debug("skipping %s because is not file", uri)
					continue
				}
			}

			ds, err := fs.GetDatastream(uri, cfg)
			if err != nil {
				df.Context.CaptureErr(g.Error(err, "Unable to process "+uri))
				return
			}
			pushDatastream(ds)

			// when pulling from local disk, process one file at a time
			if fs.FsType() == dbio.TypeFileLocal {
				ds.WaitClosed()
			}
		}

	}()

	go df.PushStreamChan(dsCh)

	// wait for first ds to start streaming.
	// columns need to be populated
	err = df.WaitReady()
	if err != nil {
		return df, g.Error(err)
	}

	return df, nil
}

// GetDataflowViaDuckDB returns a dataflow from specified paths in specified FileSysClient
func GetDataflowViaDuckDB(fs FileSysClient, uri string, nodes FileNodes, cfg iop.FileStreamConfig) (df *iop.Dataflow, err error) {
	if len(nodes.Files()) == 0 {
		err = g.Error("Provided 0 files for: %#v", nodes)
		return
	}

	df = iop.NewDataflowContext(fs.Context().Ctx, cfg.Limit)
	dsCh := make(chan *iop.Datastream)
	fs.setDf(df)

	go func() {
		defer close(dsCh)

		ds := iop.NewDatastreamContext(fs.Context().Ctx, nil)
		ds.SafeInference = true
		ds.SchemaOnly = cfg.SchemaOnly
		ds.SetMetadata(fs.GetProp("METADATA"))
		ds.Metadata.StreamURL.Value = uri
		ds.SetConfig(fs.Props())

		go func() {
			// recover from panic
			defer func() {
				if r := recover(); r != nil {
					err := g.Error("panic occurred! %#v\n%s", r, string(debug.Stack()))
					ds.Context.CaptureErr(err)
				}
			}()

			// manage concurrency
			defer fs.Context().Wg.Read.Done()
			fs.Context().Wg.Read.Add()

			g.Debug("reading datastream from %s [format=%s, nodes=%d]", uri, cfg.Format, len(nodes.Files()))

			uris := strings.Join(nodes.Files().URIs(), iop.DuckDbURISeparator)

			// no reader needed for iceberg, delta, duckdb will handle it
			cfg.SetProp("fs_props", g.Marshal(fs.Props()))
			switch cfg.Format {
			case dbio.FileTypeParquet:
				err = ds.ConsumeParquetReaderDuckDb(uris, cfg)
			case dbio.FileTypeCsv:
				err = ds.ConsumeCsvReaderDuckDb(uris, cfg)
			default:
				err = g.Error("unhandled format %s", cfg.Format)
			}

			if err != nil {
				ds.Context.CaptureErr(g.Error(err, "Error consuming reader for %s", uri))
			}

		}()

		dsCh <- ds

	}()

	go df.PushStreamChan(dsCh)

	// wait for first ds to start streaming.
	// columns need to be populated
	err = df.WaitReady()
	if err != nil {
		return df, g.Error(err)
	}

	return df, nil
}

func WriteDataflowViaDuckDB(fs FileSysClient, df *iop.Dataflow, uri string) (bw int64, err error) {

	fileReadyChn := make(chan FileReady, 10000)

	g.Trace("writing dataflow via duckdb to %s", uri)
	go func() {
		for range fileReadyChn {
			// do nothing, wait for completion
		}
	}()

	sp := iop.NewStreamProcessor()
	sp.SetConfig(fs.Client().Props())

	return WriteDataflowReadyViaDuckDB(fs, df, uri, fileReadyChn, sp.Config)
}

// WriteDataflowViaDuckDB writes to parquet / csv via duckdb
func WriteDataflowReadyViaDuckDB(fs FileSysClient, df *iop.Dataflow, uri string, fileReadyChn chan FileReady, sc iop.StreamConfig) (bw int64, err error) {
	defer close(fileReadyChn)

	folder := path.Join(env.GetTempFolder(), g.RandSuffix("duckdb", 3))
	df.Defer(func() { env.RemoveAllLocalTempFile(folder) })

	// export to local file
	if err = os.MkdirAll(folder, 0755); err != nil {
		err = g.Error(err, "Could not create temp output folder")
		return bw, err
	}

	props := g.MapToKVArr(fs.Props())
	duck := iop.NewDuckDb(fs.Context().Ctx, props...) // a cancelled run stops the query

	if val := fs.GetProp("COMPRESSION"); val != "" && sc.Compression == iop.NoneCompressorType {
		sc.Compression = iop.CompressorType(strings.ToLower(val))
	}

	if val := fs.GetProp("FILE_MAX_BYTES"); val != "" && sc.FileMaxBytes == 0 {
		sc.FileMaxBytes = cast.ToInt64(val)
	}

	if val := cast.ToInt64(fs.GetProp("FILE_MAX_ROWS")); val > 0 {
		sc.FileMaxRows = val
	}

	// merge into single stream to push into duckdb
	duckSc := duck.DefaultCsvConfig()
	duckSc.FileMaxRows = sc.FileMaxRows
	duckSc.TargetType = sc.TargetType
	duckSc.BinaryAsHex = sc.BinaryAsHex

	if duckSc.Format, err = duck.SessionFormat(); err != nil {
		return bw, err
	}

	streamPartChn, err := duck.DataflowToHttpStream(df, duckSc)
	if err != nil {
		return bw, g.Error(err)
	}

	// Unblock the producer on any early return below (delete failure, copy
	// error). Otherwise it stays parked on an unbuffered send and hangs.
	var cancelStream context.CancelFunc
	defer func() {
		if cancelStream != nil {
			cancelStream()
		}
	}()

	fileFormat := dbio.FileType(strings.ToLower(cast.ToString(fs.GetProp("FORMAT"))))
	if fileFormat == dbio.FileTypeNone {
		fileFormat = InferFileFormat(uri)
	}

	if deleteURI := uri; sc.DeleteFile {
		if strings.Contains(deleteURI, "*") {
			deleteURI = GetDeepestParent(deleteURI) // get target folder, since split by files
		}
		err = Delete(fs, deleteURI)
		if err != nil {
			err = g.Error(err, "Could not delete uri")
			return bw, err
		}
	}

	for streamPart := range streamPartChn {
		cancelStream = streamPart.Cancel
		copyOptions := iop.DuckDbCopyOptions{
			Format:        fileFormat,
			Compression:   sc.Compression,
			FileSizeBytes: sc.FileMaxBytes,
			GeometryCRS:   fs.GetProp("geometry_crs"),
			Columns:       streamPart.Columns,
			HexBinary:     duckSc.Format == dbio.FileTypeCsv,
		}

		// if * is specified, set default FileSizeBytes,
		if strings.Contains(uri, "*") && copyOptions.FileSizeBytes == 0 && duckSc.FileMaxRows == 0 {
			copyOptions.FileSizeBytes = 50 * 1024 * 1024 // 50MB default file size
		}

		// generate sql for export
		switch fs.FsType() {
		case dbio.TypeFileLocal:
			localPath := strings.ReplaceAll(uri, "file://", "")
			// copy files bytes recursively to target
			if strings.Contains(localPath, "*") {
				localPath = GetDeepestParent(localPath) // get target folder, since split by files
				localPath = strings.TrimRight(localPath, "/")
			}

			// Trailing slash (dated folders like .../2026/08/23/) is a
			// directory target. DuckDB COPY TO a directory fails with
			// "Is a directory" unless we write a file inside it.
			asDir := strings.HasSuffix(localPath, "/") || strings.HasSuffix(localPath, string(os.PathSeparator))
			if asDir {
				localPath = strings.TrimRight(localPath, `/\`)
				os.MkdirAll(localPath, 0755)
				localPath = g.F("%s/data_%03d.parquet", localPath, streamPart.Index+1)
			}

			// create the parent folder if needed
			parent := path.Dir(localPath)
			if err = os.MkdirAll(parent, 0755); err != nil {
				err = g.Error(err, "Could not create output folder")
				return bw, err
			}
			if duckSc.FileMaxRows > 0 {
				copyOptions.FileSizeBytes = 0 // since we are splitting by rows already
				if !asDir {                   // a dir target already has its file name
					os.MkdirAll(localPath, 0755) // make root dir first
					localPath = g.F("%s/data_%03d.parquet", localPath, streamPart.Index+1)
				}
			}

			sql, err := duck.GenerateCopyStatement(streamPart.FromExpr, localPath, copyOptions)
			if err != nil {
				err = g.Error(err, "Could not generate duckdb copy statement")
				return bw, err
			}
			_, err = duck.Exec(sql)
			streamPart.Done()
			if err != nil {
				if df.Err() != nil {
					err = df.Err() // the stream error is the cause, duckdb only saw a short read
				}
				err = g.Error(err, "Could not write to file")
				return bw, err
			}

			// get bytes written
			bw0, _ := g.PathSize(localPath)
			node := FileNode{URI: g.F("file://%s", localPath), Size: cast.ToUint64(bw0)}
			fileReadyChn <- FileReady{streamPart.Columns, node, bw, cast.ToString(streamPart.Index)}
			g.Trace("wrote file: %s", g.Marshal(node))
			bw = bw + bw0

		default:
			// copy to temp file locally, then upload
			localRoot := env.CleanWindowsPath(path.Join(folder, "output")) // could be file or dir
			localPath := localRoot

			if duckSc.FileMaxRows > 0 {
				copyOptions.FileSizeBytes = 0 // since we are splitting by rows already
				os.MkdirAll(localRoot, 0755)  // make root dir first
				localPath = g.F("%s/data_%03d.parquet", localRoot, streamPart.Index+1)
			}

			sql, err := duck.GenerateCopyStatement(streamPart.FromExpr, localPath, copyOptions)
			if err != nil {
				err = g.Error(err, "Could not generate duckdb copy statement")
				return bw, err
			}

			_, err = duck.Exec(sql)
			streamPart.Done()
			if err != nil {
				if df.Err() != nil {
					err = df.Err() // the stream error is the cause, duckdb only saw a short read
				}
				err = g.Error(err, "Could not write to file")
				return bw, err
			}

			// copy files bytes recursively to target
			if strings.Contains(uri, "*") {
				uri = GetDeepestParent(uri) // get target folder, since split by files
			}

			written, err := CopyFromLocalRecursive(fs, localRoot, uri)
			if err != nil {
				err = g.Error(err, "Could not write to file")
				return bw, err
			}

			// push to channel
			bw0, _ := g.PathSize(localPath)
			node := FileNode{URI: uri, Size: cast.ToUint64(bw0)}
			fileReadyChn <- FileReady{streamPart.Columns, node, bw0, cast.ToString(streamPart.Index)}

			g.Trace("wrote file: %s", g.Marshal(node))

			// if single file, delete so we don't copy again
			if localPath != localRoot {
				env.RemoveLocalTempFile(localPath)
			}
			bw += written
		}

	}

	return
}

// MakeDatastream create a datastream from a reader
func MakeDatastream(reader io.Reader, cfg map[string]string) (ds *iop.Datastream, err error) {

	data, reader2, err := g.Peek(reader, 0)
	if err != nil {
		return nil, err
	}

	peekStr := string(data)
	if strings.HasPrefix(peekStr, "[") || strings.HasPrefix(peekStr, "{") || cfg["format"] == "json" || cfg["format"] == "geojson" {
		ds = iop.NewDatastream(iop.Columns{})
		ds.SafeInference = true
		ds.SetConfig(cfg)
		err = ds.ConsumeJsonReader(reader2)
		if err != nil {
			return nil, err
		}
	} else if strings.HasPrefix(peekStr, "ARROW1") || cfg["format"] == "arrow" {
		ds = iop.NewDatastream(iop.Columns{})
		ds.SetConfig(cfg)
		if strings.HasPrefix(peekStr, "ARROW1") {
			// if file format
			err = ds.ConsumeArrowReader(reader2)
		} else {
			// assume stream format
			err = ds.ConsumeArrowReaderStream(reader2)
		}
		if err != nil {
			return nil, err
		}
	} else {
		csv := iop.CSV{Reader: reader2, Config: cfg}
		ds, err = csv.ReadStream()
		if err != nil {
			return nil, err
		}
	}

	return ds, nil
}

// Write writer to a writer from a reader
func Write(reader io.Reader, writer io.Writer) (bw int64, err error) {
	bw, err = io.Copy(writer, reader)
	if err != nil {
		err = g.Error(err, "Error writing from reader")
	}
	return
}

// TestFsPermissions tests read/write permisions
func TestFsPermissions(fs FileSysClient, pathURL string) (err error) {
	testString := "abcde"

	// Create file/folder
	bw, err := fs.Write(pathURL, strings.NewReader(testString))
	if err != nil {
		return g.Error(err, "failed testing permissions: Create file/folder")
	} else if bw == 0 {
		return g.Error("failed testing permissions: Create file/folder returned 0 bytes")
	}

	// List File
	paths, err := fs.List(pathURL)
	if err != nil {
		return g.Error(err, "failed testing permissions: List File")
	} else if len(paths) == 0 {
		return g.Error("failed testing permissions: List File is zero")
	}

	// Read File
	reader, err := fs.GetReader(pathURL)
	if err != nil {
		return g.Error(err, "failed testing permissions: Read File")
	}

	content, err := io.ReadAll(reader)
	if err != nil {
		return g.Error(err, "failed testing permissions: Read File, reading reader")
	}

	if string(content) != testString {
		return g.Error("failed testing permissions: Read File content mismatch")
	}

	// Delete file/folder
	err = Delete(fs, pathURL)
	if err != nil {
		return g.Error(err, "failed testing permissions: Delete file/folder")
	}

	return
}

func isFiletype(fileType dbio.FileType, paths ...string) bool {
	fileCnt := 0
	dirCnt := 0

	ext := fileType.Ext()
	for _, path := range paths {
		if strings.HasSuffix(path, "/") {
			dirCnt++
			continue
		}

		if strings.HasSuffix(path, ext) || strings.Contains(path, ext+".") {
			fileCnt++
		}
	}
	return fileCnt > 0 && len(paths) == fileCnt+dirCnt
}

func MergeReaders(fs FileSysClient, fileType dbio.FileType, nodes FileNodes, cfg iop.FileStreamConfig) (ds *iop.Datastream, err error) {
	if len(nodes) == 0 {
		err = g.Error("Provided 0 files for: %#v", nodes)
		return
	}

	// infer if missing
	if string(fileType) == "" {
		fileType = InferFileFormat(nodes[0].URI)
	}

	pipeR, pipeW := io.Pipe()

	url := fs.GetProp("url")
	ds = iop.NewDatastreamContext(fs.Context().Ctx, nil)
	ds.SafeInference = true
	ds.SchemaOnly = cfg.SchemaOnly
	ds.SetMetadata(fs.GetProp("METADATA"))
	ds.Metadata.StreamURL.Value = url
	ds.SetConfig(fs.Client().Props())
	ds.Sp.Config.Select = cfg.Select
	g.Debug("reading single datastream from %s [format=%s]", url, fileType)

	setError := func(err error) {
		ds.Context.CaptureErr(err)
		ds.Context.Cancel()
		fs.Context().CaptureErr(err)
		fs.Context().Cancel()
		g.LogError(err)
	}

	// excluding files
	includeAll := len(cfg.FileSelect) == 0 // if empty, include all
	includeMap := map[string]struct{}{}
	excludeMap := map[string]struct{}{}
	if !includeAll {
		for _, name := range cfg.FileSelect {
			if strings.HasPrefix(name, "-!") {
				excludeMap[strings.TrimPrefix(name, "-!")] = struct{}{}
			} else {
				includeMap[name] = struct{}{}
			}
		}
	}

	concurrency := runtime.NumCPU()
	switch {
	case fs.GetProp("CONCURRENCY") != "":
		concurrency = cast.ToInt(fs.GetProp("CONCURRENCY"))
	case g.In(fs.FsType(), dbio.TypeFileS3, dbio.TypeFileGoogle, dbio.TypeFileAzure):
		switch {
		// lots of small files (less than 50kb)
		case len(nodes) > 100 && nodes.AvgSize() < uint64(50*1024):
			concurrency = 20
		default:
			concurrency = 10
		}
	case fs.FsType() == dbio.TypeFileLocal:
		concurrency = 3
	case concurrency == 1:
		concurrency = 3
	}

	// CSV/JSON are read one file at a time. XML is copied one file at a time.
	channelConsume := g.In(fileType, dbio.FileTypeCsv, dbio.FileTypeJson, dbio.FileTypeJsonLines, dbio.FileTypeGeojson)

	g.Debug("merging %s readers of %d files [concurrency=%d] from %s", fileType, len(nodes), concurrency, url)
	nodeChn := make(chan *iop.ReaderReady, concurrency)
	readerChn := make(chan *iop.ReaderReady, concurrency)
	go func() {
		defer close(nodeChn)

		seen := map[string]struct{}{}
		for _, node := range nodes {
			if strings.HasSuffix(node.URI, "/") {
				g.Debug("skipping %s because is not file", node.URI)
				continue
			}

			// stores like Google Drive can list the same path more than once
			if _, ok := seen[node.URI]; ok {
				g.Debug("skipping duplicate listing of %s", node.URI)
				continue
			}
			seen[node.URI] = struct{}{}

			if !includeAll {
				_, uriExclude := excludeMap[node.URI]
				_, pathExclude := excludeMap[node.Path()]
				_, uriInclude := includeMap[node.URI]
				_, pathInclude := includeMap[node.Path()]

				// a selected folder includes the files in it, such as the partitions of a range
				for name := range includeMap {
					if strings.HasSuffix(name, "/") && (strings.HasPrefix(node.URI, name) || strings.HasPrefix(node.Path(), name)) {
						pathInclude = true
						break
					}
				}

				if (uriExclude || pathExclude) || (!uriInclude && !pathInclude) {
					g.Debug("skipping %s", node.URI)
					continue
				}
			}

			node := node
			r := &iop.ReaderReady{URI: node.URI}
			r.Open = func() (io.Reader, error) {
				g.Debug("processing reader from %s", node.URI)
				reader, err := fs.Self().GetReader(node.URI)
				if err != nil {
					return nil, g.Error(err, "Error getting reader for %s", node.URI)
				}
				return reader, nil
			}

			select {
			case nodeChn <- r:
			case <-ds.Context.Ctx.Done():
				return
			}
		}
	}()

	// Prefetch pool: open bodies ahead of the consumer, bounded by the worker
	// count plus the channel buffer. A body that a remote store resets while
	// it waits is reopened at read time (see iop.ReaderReady.Read).
	go func() {
		defer close(readerChn)

		wg := sync.WaitGroup{}
		for i := 0; i < concurrency; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for r := range nodeChn {
					select {
					case <-ds.Context.Ctx.Done():
						// stream ended; pass unopened for the drain to close
					default:
						r.Prefetch()
					}
					select {
					case readerChn <- r:
					case <-ds.Context.Ctx.Done():
						r.Close()
						return
					}
				}
			}()
		}
		wg.Wait()
	}()

	if channelConsume {
		pipeW.Close()

		switch fileType {
		case dbio.FileTypeJson, dbio.FileTypeJsonLines, dbio.FileTypeGeojson:
			err = ds.ConsumeJsonReaderChl(readerChn, false)
		case dbio.FileTypeCsv:
			err = ds.ConsumeCsvReaderChl(readerChn)
		}

	} else {

		go func() {
			defer pipeW.Close()

			for reader := range readerChn {
				src, rerr := reader.GetReader()
				if rerr != nil {
					reader.Close()
					setError(g.Error(rerr, "Error getting reader"))
					for leftover := range readerChn {
						leftover.Close()
					}
					return
				}

				_, rerr = io.Copy(pipeW, src)
				reader.Close()
				if rerr != nil {
					setError(g.Error(rerr, "Error copying reader to pipe writer"))
					for leftover := range readerChn {
						leftover.Close()
					}
					return
				}

				if cfg.Limit > 0 && (ds.Limited(cfg.Limit) || len(ds.Buffer) >= cfg.Limit) {
					for leftover := range readerChn {
						leftover.Close()
					}
					return
				}
			}
		}()

		switch fileType {
		case dbio.FileTypeJson, dbio.FileTypeJsonLines, dbio.FileTypeGeojson:
			err = ds.ConsumeJsonReader(pipeR)
		case dbio.FileTypeXml:
			err = ds.ConsumeXmlReader(pipeR)
		case dbio.FileTypeCsv:
			err = ds.ConsumeCsvReader(pipeR)
		default:
			return ds, g.Error("unrecognized fileType (%s) for MergeReaders", fileType)
		}
	}
	if err != nil {
		return ds, g.Error(err, "Error consuming reader for fileType: '%s'", fileType)
	}

	return ds, nil
}

func InferFileFormat(path string, defaults ...dbio.FileType) dbio.FileType {
	path = strings.TrimSpace(strings.ToLower(path))

	for _, fileType := range []dbio.FileType{dbio.FileTypeCsv, dbio.FileTypeJsonLines, dbio.FileTypeArrow, dbio.FileTypeJson, dbio.FileTypeGeojson, dbio.FileTypeXml, dbio.FileTypeParquet, dbio.FileTypeAvro, dbio.FileTypeSAS, dbio.FileTypeExcel} {
		for _, ext := range fileType.Exts() {
			if strings.HasSuffix(path, ext) || strings.Contains(path, ext+".") {
				return fileType
			}
		}
	}

	if len(defaults) > 0 {
		return defaults[0]
	}

	// default is csv
	return dbio.FileTypeCsv
}

// CopyFromLocalRecursive copies a local file or directory recursively to a remote filesystem
func CopyFromLocalRecursive(fs FileSysClient, localPath string, remotePath string) (totalBytes int64, err error) {
	// Check if source exists
	info, err := os.Stat(localPath)
	if err != nil {
		return 0, g.Error(err, "Error accessing local path: "+localPath)
	}

	// If it's a single file, copy it directly
	if !info.IsDir() {
		file, err := os.Open(localPath)
		if err != nil {
			return 0, g.Error(err, "Error opening local file: "+localPath)
		}
		defer file.Close()

		bw, err := fs.Write(remotePath, file)
		if err != nil {
			return 0, g.Error(err, "Error writing to remote path: "+remotePath)
		}
		return bw, nil
	}

	// create context
	concurrency := cast.ToInt(fs.GetProp("concurrency"))
	if concurrency == 0 {
		concurrency = 10
	}
	copyContext := g.NewContext(fs.Context().Ctx, concurrency)

	// copy function for each file
	copyFile := func(path string, info os.FileInfo, err error) error {
		defer copyContext.Wg.Write.Done()

		if err != nil {
			return g.Error(err, "Error walking path: "+path)
		}

		// Skip directories themselves
		if info.IsDir() {
			return nil
		}

		// Calculate relative path to maintain directory structure
		relPath, err := filepath.Rel(localPath, path)
		if err != nil {
			return g.Error(err, "Error getting relative path for: "+path)
		}

		// Convert path separators to forward slashes for consistency
		relPath = filepath.ToSlash(relPath)

		// Construct remote path
		remoteFilePath := remotePath
		if !strings.HasSuffix(remotePath, "/") {
			remoteFilePath += "/"
		}
		remoteFilePath += relPath

		// Open and copy the file
		file, err := os.Open(path)
		if err != nil {
			return g.Error(err, "Error opening file: "+path)
		}
		defer file.Close()

		bw, err := fs.Write(remoteFilePath, file)
		if err != nil {
			return g.Error(err, "Error writing to remote path: "+remoteFilePath)
		}

		totalBytes += bw
		return nil
	}

	// For directories, walk through and copy each file
	g.Debug("copying files to remote path => %s", remotePath)
	err = filepath.Walk(localPath, func(path string, info os.FileInfo, err error) error {
		copyContext.Wg.Write.Add()
		go func() {
			if err = copyFile(path, info, err); err != nil {
				copyContext.CaptureErr(err)
			}
		}()
		return err
	})

	copyContext.Wg.Write.Wait()

	if err != nil {
		return totalBytes, g.Error(err, "Error during recursive copy")
	}

	if err = copyContext.Err(); err != nil {
		return totalBytes, g.Error(err, "Error during recursive copy")
	}

	return totalBytes, nil
}

// CopyFromRemoteNodes copies the nodes to local path maintaining the same folder structure
func CopyFromRemoteNodes(fs FileSysClient, url string, nodes FileNodes, localRoot string) (totalBytes int64, localNodes FileNodes, err error) {
	if len(nodes) == 0 {
		return 0, nil, g.Error("No files provided in nodes")
	}

	// Create context for managing concurrency
	concurrency := cast.ToInt(fs.GetProp("concurrency"))
	if concurrency == 0 {
		concurrency = 10
	}
	copyContext := g.NewContext(fs.Context().Ctx, concurrency)

	// Find the deepest common parent path
	commonParent := GetDeepestParent(url)

	// Create base local directory if it doesn't exist
	err = os.MkdirAll(localRoot, 0755)
	if err != nil {
		return 0, nil, g.Error(err, "Error creating local directory: "+localRoot)
	}

	// Copy function for each file
	copyFile := func(node FileNode) {
		defer copyContext.Wg.Read.Done()

		if node.IsDir {
			return
		}

		// Get relative path from the common parent
		relPath := strings.TrimPrefix(node.Path(), commonParent)
		relPath = strings.TrimPrefix(relPath, "/")

		// Construct local file path
		localFilePath := filepath.Join(localRoot, relPath)

		// Create parent directory if it doesn't exist
		err = os.MkdirAll(filepath.Dir(localFilePath), 0755)
		if err != nil {
			copyContext.CaptureErr(g.Error(err, "Error creating local directory: "+filepath.Dir(localFilePath)))
			return
		}

		// Get reader from remote file
		reader, err := fs.GetReader(node.URI)
		if err != nil {
			copyContext.CaptureErr(g.Error(err, "Error getting reader for: "+node.URI))
			return
		}

		// Create local file
		file, err := os.Create(localFilePath)
		if err != nil {
			copyContext.CaptureErr(g.Error(err, "Error creating local file: "+localFilePath))
			return
		}
		defer file.Close()

		// Copy the content
		written, err := io.Copy(file, reader)
		if err != nil {
			copyContext.CaptureErr(g.Error(err, "Error copying file content for: "+node.URI))
			return
		}

		atomic.AddInt64(&totalBytes, written)

		// Add to localNodes with updated local path
		localNode := node
		localNode.Size = cast.ToUint64(written)
		localNode.URI = "file://" + localFilePath
		copyContext.Mux.Lock()
		localNodes = append(localNodes, localNode)
		copyContext.Mux.Unlock()

		g.Trace("copied %s to %s [%d bytes]", node.URI, localFilePath, written)
	}

	// Process each file concurrently
	g.Debug("copying %d files from remote to %s for local processing", len(nodes), localRoot)
	for _, node := range nodes {
		copyContext.Wg.Read.Add()
		go copyFile(node)
	}

	copyContext.Wg.Read.Wait()
	if err = copyContext.Err(); err != nil {
		return totalBytes, localNodes, g.Error(err, "Error during remote nodes copy")
	}

	return totalBytes, localNodes, nil
}

// CopyFromRemoteRecursive copies a remote file or directory recursively to a local filesystem
func CopyFromRemoteRecursive(fs FileSysClient, remotePath string, localPath string) (totalBytes int64, err error) {
	// Check if source exists by listing files
	nodes, err := fs.ListRecursive(remotePath)
	if err != nil {
		return 0, g.Error(err, "Error accessing remote path: "+remotePath)
	}

	if len(nodes) == 0 {
		return 0, g.Error("No files found at remote path: %s", remotePath)
	}

	// If it's a single file, copy it directly
	if len(nodes) == 1 && !nodes[0].IsDir {
		// Create parent directory if it doesn't exist
		err = os.MkdirAll(localPath, 0755)
		if err != nil {
			return 0, g.Error(err, "Error creating local directory: "+localPath)
		}

		// Get reader from remote file
		reader, err := fs.GetReader(nodes[0].URI)
		if err != nil {
			return 0, g.Error(err, "Error getting reader for: "+nodes[0].URI)
		}

		// Get the filename from the remote path
		_, filename := filepath.Split(nodes[0].Path())
		localFilePath := filepath.Join(localPath, filename)

		// Create local file
		file, err := os.Create(localFilePath)
		if err != nil {
			return 0, g.Error(err, "Error creating local file: "+localFilePath)
		}
		defer file.Close()

		// Copy the content
		written, err := io.Copy(file, reader)
		if err != nil {
			return 0, g.Error(err, "Error copying file content for: "+nodes[0].URI)
		}

		g.Debug("copied %s to %s [%d bytes]", nodes[0].URI, localFilePath, written)
		return written, nil
	}

	// Create context for managing concurrency
	concurrency := cast.ToInt(fs.GetProp("concurrency"))
	if concurrency == 0 {
		concurrency = 10
	}
	copyContext := g.NewContext(fs.Context().Ctx, concurrency)

	// Create base local directory if it doesn't exist
	err = os.MkdirAll(localPath, 0755)
	if err != nil {
		return 0, g.Error(err, "Error creating local directory: "+localPath)
	}

	// Copy function for each file
	copyFile := func(node FileNode) {
		defer copyContext.Wg.Write.Done()

		// Get relative path from the remote base path
		remoteFullPath, err := fs.GetPath(node.URI)
		if err != nil {
			copyContext.CaptureErr(g.Error(err, "Error getting remote path: "+node.URI))
			return
		}

		baseRemotePath, err := fs.GetPath(remotePath)
		if err != nil {
			copyContext.CaptureErr(g.Error(err, "Error getting base remote path: "+remotePath))
			return
		}

		relPath := strings.TrimPrefix(remoteFullPath, strings.TrimSuffix(baseRemotePath, "/")+"/")
		if relPath == "" {
			// This is the root directory itself
			return
		}

		// Construct local file path
		localFilePath := filepath.Join(localPath, relPath)

		// Create parent directory if it doesn't exist
		err = os.MkdirAll(filepath.Dir(localFilePath), 0755)
		if err != nil {
			copyContext.CaptureErr(g.Error(err, "Error creating local directory: "+filepath.Dir(localFilePath)))
			return
		}

		// Get reader from remote file
		reader, err := fs.GetReader(node.URI)
		if err != nil {
			copyContext.CaptureErr(g.Error(err, "Error getting reader for: "+node.URI))
			return
		}

		// Create local file
		file, err := os.Create(localFilePath)
		if err != nil {
			copyContext.CaptureErr(g.Error(err, "Error creating local file: "+localFilePath))
			return
		}
		defer file.Close()

		// Copy the content
		written, err := io.Copy(file, reader)
		if err != nil {
			copyContext.CaptureErr(g.Error(err, "Error copying file content for: "+node.URI))
			return
		}

		atomic.AddInt64(&totalBytes, written)
		g.Debug("copied %s to %s [%d bytes]", node.URI, localFilePath, written)
	}

	// Process each file concurrently
	g.Debug("copying files from %s to %s", remotePath, localPath)
	for _, node := range nodes {
		if !node.IsDir {
			copyContext.Wg.Write.Add()
			go copyFile(node)
		}
	}

	copyContext.Wg.Write.Wait()
	if err = copyContext.Err(); err != nil {
		return totalBytes, g.Error(err, "Error during recursive copy")
	}

	return totalBytes, nil
}

// CopyRecursive copies from/to remote systems by streaming. The folder
// structure should be maintained. The read/write operations should be done concurrently.
func CopyRecursive(fromFs, toFs FileSysClient, fromPath, toPath string) (totalBytes int64, err error) {
	fromPath = NormalizeURI(fromFs, fromPath)
	toPath = NormalizeURI(toFs, toPath)

	// List all files from source
	nodes, err := fromFs.ListRecursive(fromPath)
	if err != nil {
		return 0, g.Error(err, "Error listing source path: "+fromPath)
	}

	if len(nodes) == 0 {
		return 0, g.Error("No files found at source path: %s", fromPath)
	}

	// Create context for managing concurrency
	concurrency := cast.ToInt(fromFs.GetProp("concurrency"))
	if concurrency == 0 {
		concurrency = 10
	}
	copyContext := g.NewContext(fromFs.Context().Ctx, concurrency)

	// Find the deepest common parent path for maintaining structure
	commonParent := fromPath
	if strings.Contains(fromPath, "*") || strings.Contains(fromPath, "?") {
		commonParent = GetDeepestParent(fromPath)
	}

	// Process each file concurrently
	processFile := func(node FileNode) {
		defer copyContext.Wg.Read.Done()

		if node.IsDir {
			return
		}

		// if we're copying from one file, we just use the name
		relPath := node.Name()

		// Get relative path from the common parent if some nested file
		if fromPath != node.URI {
			relPath = strings.TrimPrefix(node.URI, commonParent)
			relPath = strings.TrimPrefix(relPath, "/")
		}

		// g.Warn("node.URI = %s || commonParent = %s  || relPath = %s", node.URI, commonParent, relPath)

		destPath := toPath
		// Construct local and destination paths if toPath is folder
		if strings.HasSuffix(toPath, "/") {
			destPath = toPath + relPath
		}

		// Get reader from source file
		reader, err := fromFs.GetReader(node.URI)
		if err != nil {
			copyContext.CaptureErr(g.Error(err, "Error getting reader for: "+node.URI))
			return
		}

		// Write to destination
		writtenDest, err := toFs.Write(destPath, reader)
		if err != nil {
			copyContext.CaptureErr(g.Error(err, "Error writing to destination: "+destPath))
			return
		}

		atomic.AddInt64(&totalBytes, writtenDest)
		g.Debug("copied %s to %s [%d bytes]", node.URI, destPath, writtenDest)
	}

	// Process files concurrently
	g.Debug("copying %d files from %s to %s", len(nodes), fromPath, toPath)
	for _, node := range nodes {
		if !node.IsDir {
			copyContext.Wg.Read.Add()
			go processFile(node)
		}
	}

	copyContext.Wg.Read.Wait()
	if err = copyContext.Err(); err != nil {
		return totalBytes, g.Error(err, "Error during recursive copy")
	}

	return totalBytes, nil
}

// ListFileNodes lists the files ReadDataflow reads for url: one node when the
// config names a table or a query, the selected prefixes, or the recursive
// listing of the path.
func ListFileNodes(fs FileSysClient, url string, cfg iop.FileStreamConfig) (nodes FileNodes, err error) {
	if g.In(cfg.Format, dbio.FileTypeIceberg, dbio.FileTypeDelta) || cfg.SQL != "" {
		return FileNodes{FileNode{URI: url}}, nil
	}

	if prefixes := cfg.FileSelect; len(prefixes) > 0 {
		// Check if any FileSelect entries are full URIs with scheme prefix.
		// If so, they may reference different buckets (multi-bucket access).
		fullURIPrefixes := []string{}
		relativePrefixes := []string{}

		for _, prefix := range prefixes {
			if strings.Contains(prefix, "://") {
				fullURIPrefixes = append(fullURIPrefixes, prefix)
			} else {
				relativePrefixes = append(relativePrefixes, prefix)
			}
		}

		// Handle full URI prefixes (may be from different buckets)
		for _, uri := range fullURIPrefixes {
			g.Trace("listing path (full URI): %s", uri)
			uriNodes, err := fs.Self().ListRecursive(uri)
			if err != nil {
				return nil, g.Error(err, "Error getting paths for %s", uri)
			}
			nodes = append(nodes, uriNodes...)
		}

		// Handle relative prefixes (original behavior)
		if len(relativePrefixes) > 0 {
			rootPath := GetDeepestPartitionParent(url)
			g.Trace("listing path: %s", rootPath)
			pathNodes, err := fs.Self().ListRecursive(rootPath)
			if err != nil {
				return nil, g.Error(err, "Error getting paths")
			}
			// select only prefixes
			nodes = append(nodes, pathNodes.SelectWithPrefix(relativePrefixes...)...)
		}

		return nodes, nil
	}

	g.Trace("listing path: %s", url)
	nodes, err = fs.Self().ListRecursive(url)
	if err != nil {
		return nil, g.Error(err, "Error getting paths")
	}

	return nodes, nil
}

// ArrowFileSet is the parquet or arrow files of one source stream, with the
// footer schema they all share. A remote file is copied to a local temp file
// once, so the up-front footer check and the read share one copy.
type ArrowFileSet struct {
	fs     FileSysClient
	format dbio.FileType
	uris   []string
	paths  []string
	temps  []string // the temp copy of each remote file, "" for a local file
	schema *arrow.Schema
}
