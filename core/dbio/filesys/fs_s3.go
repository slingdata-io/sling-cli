package filesys

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"
	"github.com/flarco/g"
	"github.com/flarco/g/net"
	"github.com/gobwas/glob"
	"github.com/samber/lo"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/spf13/cast"
)

func init() {
	// see https://github.com/slingdata-io/sling-cli/issues/640
	// let's set those for long-term fix
	defaults := map[string]string{
		"AWS_RESPONSE_CHECKSUM_VALIDATION": "WHEN_REQUIRED",
		"AWS_REQUEST_CHECKSUM_CALCULATION": "WHEN_REQUIRED",
	}
	for key, value := range defaults {
		if os.Getenv(key) == "" {
			os.Setenv(key, value)
		}
	}
}

// S3FileSysClient is a file system client to write file to Amazon's S3 file sys.
type S3FileSysClient struct {
	BaseFileSysClient
	context   g.Context
	bucket    string
	awsConfig aws.Config
	RegionMap map[string]string
	mux       sync.Mutex
}

// Init initializes the fs client
func (fs *S3FileSysClient) Init(ctx context.Context) (err error) {
	var instance FileSysClient
	instance = fs
	fs.BaseFileSysClient.instance = &instance
	fs.BaseFileSysClient.context = g.NewContext(ctx)

	for _, key := range g.ArrStr("BUCKET", "ACCESS_KEY_ID", "SECRET_ACCESS_KEY", "REGION", "DEFAULT_REGION", "SESSION_TOKEN", "ENDPOINT", "ROLE_ARN", "ROLE_SESSION_NAME", "PROFILE") {
		valWithoutPrefix := fs.GetProp(key)
		valWithPrefix := fs.GetProp("AWS_" + key)

		if valWithoutPrefix == "" && valWithPrefix != "" {
			fs.SetProp(key, valWithPrefix)
		} else if valWithoutPrefix != "" && valWithPrefix != "" && valWithoutPrefix != valWithPrefix {
			if g.In(key, "SECRET_ACCESS_KEY", "SESSION_TOKEN") {
				g.Warn("discrepancy for S3 Keys: AWS_%s  vs  %s  (using %s)", key, key, key)
			} else {
				g.Warn("discrepancy for S3 Keys: AWS_%s=%s  vs  %s=%s  (using %s)", key, valWithPrefix, key, valWithoutPrefix, key)
			}
		}
	}

	fs.bucket = fs.GetProp("BUCKET")
	fs.RegionMap = map[string]string{}

	return fs.Connect()
}

// Prefix returns the url prefix
func (fs *S3FileSysClient) Prefix(suffix ...string) string {
	return g.F("%s://%s", fs.FsType().String(), fs.bucket) + strings.Join(suffix, "")
}

// GetPath returns the path of url
func (fs *S3FileSysClient) GetPath(uri string) (path string, err error) {
	// normalize, in case url is provided without prefix
	uri = NormalizeURI(fs, uri)

	host, path, err := ParseURL(uri)
	if err != nil {
		return
	}

	// If URI specifies a different bucket, update fs.bucket to use it.
	// This allows multi-bucket access with a single connection.
	if fs.bucket != host && host != "" {
		fs.bucket = host
	}

	return path, err
}

// getBucketAndPath extracts the bucket and key from a URI without mutating fs.bucket.
// This is safe for concurrent use when reading from multiple buckets.
func (fs *S3FileSysClient) getBucketAndPath(uri string) (bucket, path string, err error) {
	// normalize, in case url is provided without prefix
	uri = NormalizeURI(fs, uri)

	host, path, err := ParseURL(uri)
	if err != nil {
		return
	}

	// Use the bucket from the URI if specified, otherwise fall back to connection's bucket
	bucket = host
	if bucket == "" {
		bucket = fs.bucket
	}

	return bucket, path, err
}

const defaultRegion = "us-east-1"

type fakeWriterAt struct {
	w io.Writer
}

func (fw fakeWriterAt) WriteAt(p []byte, offset int64) (n int, err error) {
	// ignore 'offset' because we forced sequential downloads
	return fw.w.Write(p)
}

// Connect initiates the S3 client
func (fs *S3FileSysClient) Connect() (err error) {

	endpoint := fs.GetProp("endpoint")

	// via SSH tunnel
	if sshTunnelURL := fs.GetProp("ssh_tunnel"); sshTunnelURL != "" {

		endpointU, err := url.Parse(endpoint)
		if err != nil {
			return g.Error(err, "could not parse endpoint URL for SSH forwarding")
		}

		endpointPort := cast.ToInt(endpointU.Port())
		if endpointPort == 0 {
			if strings.HasPrefix(endpoint, "https") {
				endpointPort = 443
			} else if strings.HasPrefix(endpoint, "http") {
				endpointPort = 80
			}
		}

		tunnelPrivateKey := fs.GetProp("ssh_private_key")
		tunnelPassphrase := fs.GetProp("ssh_passphrase")

		sshOptions := iop.NewSSHOptions(func(key string) string { return fs.GetProp(key) })
		localPort, err := iop.OpenTunnelSSH(endpointU.Hostname(), endpointPort, sshTunnelURL, tunnelPrivateKey, tunnelPassphrase, sshOptions)
		if err != nil {
			return g.Error(err, "could not connect to ssh tunnel server")
		}

		// Preserve the protocol scheme when setting the tunnel endpoint
		scheme := "http"
		if strings.HasPrefix(endpoint, "https") {
			scheme = "https"
		}
		fs.SetProp("endpoint", scheme+"://127.0.0.1:"+cast.ToString(localPort))
	}

	region := fs.GetProp("REGION", "DEFAULT_REGION")
	if region == "" {
		region = defaultRegion
	}

	// Configure HTTP client with connection settings to handle "connection reset by peer" errors.
	// No client-wide Timeout: it caps the whole request including body reads, which truncates
	// large/slow object transfers. The Transport timeouts below bound the connect/handshake/
	// header phases that actually need it.
	httpClient := &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:          100,              // Maximum idle connections across all hosts
			MaxIdleConnsPerHost:   20,               // Maximum idle connections per host
			IdleConnTimeout:       90 * time.Second, // How long to keep idle connections open
			TLSHandshakeTimeout:   10 * time.Second, // TLS handshake timeout
			ExpectContinueTimeout: 1 * time.Second,  // Time to wait for server's first response headers
			ResponseHeaderTimeout: 10 * time.Second, // Time to wait for server's response headers
		},
	}

	// Allow opting into a whole-request deadline
	if timeoutStr := fs.GetProp("HTTP_TIMEOUT"); timeoutStr != "" {
		if timeout, err := time.ParseDuration(timeoutStr); err == nil {
			httpClient.Timeout = timeout
		}
	}

	// Configure retry options
	maxRetryAttempts := 3 // Default retry attempts
	if maxRetries := fs.GetProp("MAX_RETRIES"); maxRetries != "" {
		if attempts := cast.ToInt(maxRetries); attempts > 0 {
			maxRetryAttempts = attempts
			g.Debug("S3 client configured with %d retry attempts", attempts)
		}
	}

	retryOptions := retry.NewStandard(func(o *retry.StandardOptions) {
		o.MaxAttempts = maxRetryAttempts
		o.MaxBackoff = 20 * time.Second
		o.Backoff = retry.NewExponentialJitterBackoff(2 * time.Second)
	})

	// Configure options for AWS SDK v2
	configOptions := []func(*config.LoadOptions) error{
		config.WithRegion(region),
		config.WithHTTPClient(httpClient),
		config.WithRetryer(func() aws.Retryer { return retryOptions }),
	}

	// Add endpoint if specified
	if endpoint != "" {
		// Get the updated endpoint value in case it was modified (e.g., by SSH tunnel)
		finalEndpoint := fs.GetProp("endpoint")

		// Ensure final endpoint has proper protocol scheme
		if !strings.HasPrefix(finalEndpoint, "http://") && !strings.HasPrefix(finalEndpoint, "https://") {
			// Default to https for security
			finalEndpoint = "https://" + finalEndpoint
		}

		configOptions = append(configOptions, config.WithEndpointResolverWithOptions(aws.EndpointResolverWithOptionsFunc(
			func(service, region string, options ...interface{}) (aws.Endpoint, error) {
				return aws.Endpoint{
					URL: finalEndpoint,
					// OSS requires bucket.endpoint/key rather than endpoint/bucket/key.
					// Opt in so other custom endpoints retain their existing behavior.
					HostnameImmutable: !strings.EqualFold(fs.GetProp("url_style"), "vhost"),
				}, nil
			})))
	}

	if cast.ToBool(fs.GetProp("ANONYMOUS")) {
		// Use anonymous credentials for public buckets (no signing)
		configOptions = append(configOptions, config.WithCredentialsProvider(aws.AnonymousCredentials{}))
		g.Debug("using anonymous AWS credentials (no signing)")
	} else if cast.ToBool(fs.GetProp("USE_ENVIRONMENT")) {
		g.Debug("using default AWS environment credentials")
	} else if profile := fs.GetProp("PROFILE"); profile != "" {
		// Fall back to profile if specified
		configOptions = append(configOptions, config.WithSharedConfigProfile(profile))
	} else if fs.GetProp("ACCESS_KEY_ID") != "" && fs.GetProp("SECRET_ACCESS_KEY") != "" {
		configOptions = append(configOptions, config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(
			fs.GetProp("ACCESS_KEY_ID"),
			fs.GetProp("SECRET_ACCESS_KEY"),
			fs.GetProp("SESSION_TOKEN"),
		)))
	}

	fs.awsConfig, err = config.LoadDefaultConfig(fs.Context().Ctx, configOptions...)
	if err != nil {
		err = g.Error(err, "Could not load AWS configuration (did not provide ACCESS_KEY_ID/SECRET_ACCESS_KEY or default AWS profile).")
		return
	}

	if role := fs.GetProp("ROLE_ARN"); role != "" {
		stsSvc := sts.NewFromConfig(fs.awsConfig)
		fs.awsConfig.Credentials = stscreds.NewAssumeRoleProvider(stsSvc, role)
	}

	return
}

// getSession returns the aws config and sets the region based on the bucket
func (fs *S3FileSysClient) getConfig() aws.Config {
	return fs.getConfigForBucket(fs.bucket)
}

// getConfigForBucket returns the aws config with the region set for the specified bucket.
// This is safe for concurrent use when reading from multiple buckets.
func (fs *S3FileSysClient) getConfigForBucket(bucket string) aws.Config {
	fs.mux.Lock()
	defer fs.mux.Unlock()
	endpoint := fs.GetProp("ENDPOINT")
	region := fs.GetProp("REGION")

	if bucket == "" {
		return fs.awsConfig
	} else if region != "" {
		fs.RegionMap[bucket] = region
	} else if strings.HasSuffix(endpoint, ".digitaloceanspaces.com") {
		region := strings.TrimSuffix(endpoint, ".digitaloceanspaces.com")
		region = strings.TrimPrefix(region, "https://")
		fs.RegionMap[bucket] = region
	} else if strings.HasSuffix(endpoint, ".cloudflarestorage.com") {
		fs.RegionMap[bucket] = "auto"
	} else if endpoint == "" && fs.RegionMap[bucket] == "" {
		s3Client := s3.NewFromConfig(fs.awsConfig)
		region, err := manager.GetBucketRegion(fs.Context().Ctx, s3Client, bucket, func(o *s3.Options) {
			o.Region = defaultRegion
		})
		if err != nil {
			var apiErr smithy.APIError
			if errors.As(err, &apiErr) && apiErr.ErrorCode() == "NotFound" {
				g.Debug("unable to find bucket %s's region not found", bucket)
				g.Debug("Region not found for " + bucket)
			} else {
				g.Debug(g.Error(err, "Error getting Region for "+bucket).Error())
			}
		} else {
			fs.RegionMap[bucket] = region
		}
	}

	// Create a copy of the config with the appropriate region
	configCopy := fs.awsConfig.Copy()
	if fs.RegionMap[bucket] != "" {
		configCopy.Region = fs.RegionMap[bucket]
	} else {
		configCopy.Region = defaultRegion
	}

	return configCopy
}

// Delete deletes the given path (file or directory)
// path should specify the full path with scheme:
// `s3://my_bucket/key/to/file.txt`
func (fs *S3FileSysClient) delete(uri string) (err error) {
	path, err := fs.GetPath(uri)
	if err != nil {
		err = g.Error(err, "Error Parsing url: "+uri)
		return
	}

	// Create S3 service client
	svc := s3.NewFromConfig(fs.getConfig())

	nodes, err := fs.ListRecursive(uri)
	if err != nil {
		return
	}

	objects := []types.ObjectIdentifier{}
	for _, subNode := range nodes {
		subNode.URI, err = fs.GetPath(subNode.URI)
		if err != nil {
			err = g.Error(err, "Error Parsing url: "+uri)
			return
		}
		// GetPath removes the glob, and the list already matches it
		if !strings.ContainsAny(uri, "*?") && !isWithinPath(subNode.URI, path) {
			continue
		}
		objects = append(objects, types.ObjectIdentifier{Key: aws.String(subNode.URI)})
	}

	// S3 accepts at most 1000 keys per request
	for _, batch := range lo.Chunk(objects, 1000) {
		input := &s3.DeleteObjectsInput{
			Bucket: aws.String(fs.bucket),
			Delete: &types.Delete{
				Objects: batch,
				Quiet:   aws.Bool(true),
			},
		}
		_, err = svc.DeleteObjects(fs.Context().Ctx, input)
		if err != nil {
			return g.Error(err, fmt.Sprintf("Unable to delete S3 objects:\n%#v", input))
		}
	}

	// Note: AWS SDK v2 doesn't have WaitUntilObjectNotExists in the same way
	// We could implement a custom waiter if needed, but for now we'll skip this check

	return
}

func (fs *S3FileSysClient) getConcurrency() int {
	conc := cast.ToInt(fs.GetProp("CONCURRENCY"))
	if conc == 0 {
		conc = runtime.NumCPU()
	}
	return conc
}

// S3ReaderWrapper wraps an io.ReadCloser and ensures proper cleanup
type S3ReaderWrapper struct {
	io.ReadCloser
	closed bool
}

// Read implements io.Reader and automatically closes on EOF
func (r *S3ReaderWrapper) Read(p []byte) (n int, err error) {
	if r.closed {
		return 0, io.EOF
	}

	n, err = r.ReadCloser.Read(p)
	if err == io.EOF {
		r.closeOnce()
	}
	return n, err
}

// Close ensures the underlying ReadCloser is closed only once
func (r *S3ReaderWrapper) Close() error {
	return r.closeOnce()
}

func (r *S3ReaderWrapper) closeOnce() error {
	if !r.closed {
		r.closed = true
		return r.ReadCloser.Close()
	}
	return nil
}

// GetReader return a reader for the given path
// path should specify the full path with scheme:
// `s3://my_bucket/key/to/file.txt` or `s3://my_bucket/key/to/directory`
func (fs *S3FileSysClient) GetReader(uri string) (reader io.Reader, err error) {
	// Use getBucketAndKey to extract bucket and key without mutating fs.bucket.
	// This is safe for concurrent use when reading from multiple buckets.
	bucket, key, err := fs.getBucketAndPath(uri)
	if err != nil {
		return
	}

	// Get config for the specific bucket (handles region lookup)
	svc := s3.NewFromConfig(fs.getConfigForBucket(bucket))

	// Use GetObject directly for streaming
	result, err := svc.GetObject(fs.Context().Ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, g.Error(err, "Error getting S3 object -> "+key)
	}

	// Wrap the ReadCloser to ensure proper cleanup
	// AWS documentation requires closing any io.ReadCloser instances
	wrapper := &S3ReaderWrapper{ReadCloser: result.Body}

	// Set a finalizer as a safety net in case the caller doesn't read to EOF
	// This helps prevent connection leaks that cause "connection reset by peer" errors
	runtime.SetFinalizer(wrapper, (*S3ReaderWrapper).Close)

	return wrapper, nil
}

// GetWriter creates the file if non-existent and return a writer
// path should specify the full path with scheme:
// `s3://my_bucket/key/to/file.txt`
func (fs *S3FileSysClient) GetWriter(uri string) (writer io.Writer, err error) {
	key, err := fs.GetPath(uri)
	if err != nil {
		err = g.Error(err, "Error Parsing url: "+uri)
		return
	}

	// https://github.com/chanzuckerberg/s3parcp
	PartSize := int64(os.Getpagesize()) * 1024 * 10
	Concurrency := fs.getConcurrency()
	BufferSize := 10485760 // 10MB
	svc := s3.NewFromConfig(fs.getConfig())

	uploader := manager.NewUploader(svc, func(d *manager.Uploader) {
		d.PartSize = PartSize
		d.Concurrency = Concurrency
		d.BufferProvider = manager.NewBufferedReadSeekerWriteToPool(BufferSize)
	})
	uploader.Concurrency = fs.Context().Wg.Limit

	pipeR, pipeW := io.Pipe()

	fs.Context().Wg.Write.Add()
	go func() {
		// manage concurrency
		defer fs.Context().Wg.Write.Done()
		defer pipeR.Close()

		// Upload the file to S3.
		ServerSideEncryption, SSEKMSKeyId := fs.getEncryptionParams()
		_, err := uploader.Upload(fs.Context().Ctx, &s3.PutObjectInput{
			Bucket:               aws.String(fs.bucket),
			Key:                  aws.String(key),
			Body:                 pipeR,
			ServerSideEncryption: ServerSideEncryption,
			SSEKMSKeyId:          SSEKMSKeyId,
		})
		if err != nil {
			fs.Context().CaptureErr(g.Error(err, "Error uploading S3 File -> "+key))
		}
	}()

	writer = pipeW

	return
}

func (fs *S3FileSysClient) Write(uri string, reader io.Reader) (bw int64, err error) {
	key, err := fs.GetPath(uri)
	if err != nil {
		return
	}

	svc := s3.NewFromConfig(fs.getConfig())
	uploader := manager.NewUploader(svc, func(d *manager.Uploader) {
		d.RequestChecksumCalculation = fs.awsConfig.RequestChecksumCalculation
	})
	uploader.Concurrency = fs.Context().Wg.Limit

	// Create pipe to get bytes written.
	// Wrap with a buffered reader (10MB) to prevent deadlocks when the S3
	// multipart uploader blocks trying to fill a 5MB chunk while the upstream
	// pipeline (CSV → gzip → pipe) is waiting for the pipe to drain.
	pr, pw := io.Pipe()
	br := bufio.NewReaderSize(pr, 10*1024*1024)
	fs.Context().Wg.Write.Add()
	go func() {
		defer fs.Context().Wg.Write.Done()
		defer pw.Close()
		bw, err = io.Copy(pw, reader)
		if err != nil {
			fs.Context().CaptureErr(g.Error(err, "Error Copying"))
		}
	}()

	// Upload the file to S3.
	ServerSideEncryption, SSEKMSKeyId := fs.getEncryptionParams()
	_, err = uploader.Upload(fs.Context().Ctx, &s3.PutObjectInput{
		Bucket:               aws.String(fs.bucket),
		Key:                  aws.String(key),
		Body:                 br,
		ServerSideEncryption: ServerSideEncryption,
		SSEKMSKeyId:          SSEKMSKeyId,
	})
	if err != nil {
		err = g.Error(err, "failed to upload file: "+key)
		return
	}

	err = fs.Context().Err()

	return
}

// getEncryptionParams returns the encryption params if specified
func (fs *S3FileSysClient) getEncryptionParams() (sse types.ServerSideEncryption, kmsKeyId *string) {
	if val := fs.GetProp("encryption_algorithm"); val != "" {
		if g.In(val, "AES256", "aws:kms", "aws:kms:dsse") {
			sse = types.ServerSideEncryption(val)
		}
	}

	if val := fs.GetProp("encryption_kms_key"); val != "" {
		if sse != "" && g.In(string(sse), "aws:kms", "aws:kms:dsse") {
			kmsKeyId = aws.String(val)
		}
	}

	return
}

// Buckets returns the buckets found in the account
func (fs *S3FileSysClient) Buckets() (paths []string, err error) {
	// Create S3 service client
	svc := s3.NewFromConfig(fs.getConfig())
	result, err := svc.ListBuckets(fs.Context().Ctx, &s3.ListBucketsInput{})
	if err != nil {
		return nil, g.Error(err, "could not list buckets")
	}

	for _, bucket := range result.Buckets {
		paths = append(paths, g.F("s3://%s", *bucket.Name))
	}
	return
}

// List lists the file in given directory path
func (fs *S3FileSysClient) List(uri string) (nodes FileNodes, err error) {
	path, err := fs.GetPath(uri)
	if err != nil {
		return
	}

	pattern, err := makeGlob(NormalizeURI(fs, uri))
	if err != nil {
		err = g.Error(err, "Error Parsing url pattern: "+uri)
		return
	}

	g.Trace("path = %s", path)

	input := &s3.ListObjectsV2Input{
		Bucket:    aws.String(fs.bucket),
		Prefix:    aws.String(path),
		Delimiter: aws.String("/"),
	}

	// Create S3 service client
	svc := s3.NewFromConfig(fs.getConfig())

	nodes, err = fs.doList(svc, input, fs.Prefix("/"), pattern)
	if err != nil {
		return
	} else if path == "" {
		// root level
		return
	}

	// s3.List return all objects matching the path
	// need to match exactly the parent folder to not
	// return whatever objects partially match the beginning
	for _, n := range nodes {
		if !strings.HasSuffix(n.URI, "/") && path == n.Path() {
			return FileNodes{n}, err
		}
	}

	prefix := strings.TrimSuffix(path, "/") + "/"
	nodes2 := FileNodes{}
	for _, p := range nodes {
		if strings.HasPrefix(p.Path(), prefix) {
			nodes2 = append(nodes2, p)
		}
	}

	// if path is folder, need to read inside
	if len(nodes2) == 1 {
		nPath := nodes2[0]
		if strings.HasSuffix(nPath.URI, "/") && strings.TrimSuffix(nPath.URI, "/") == strings.TrimSuffix(path, "/") {
			return fs.List(nPath.URI)
		}
	} else {
		// exclude the input path if folder and is part of result (happens for digital-ocean
		nodes2 = lo.Filter(nodes2, func(n FileNode, i int) bool { return !(n.IsDir && n.Path() == path) })
	}
	return nodes2, err
}

// ListRecursive lists the file in given directory path recusively
// path should specify the full path with scheme:
// `s3://my_bucket/key/to/directory`
func (fs *S3FileSysClient) ListRecursive(uri string) (nodes FileNodes, err error) {
	path, err := fs.GetPath(uri)
	if err != nil {
		return
	}

	pattern, err := makeGlob(NormalizeURI(fs, uri))
	if err != nil {
		err = g.Error(err, "Error Parsing url pattern: "+uri)
		return
	}

	input := &s3.ListObjectsV2Input{
		Bucket: aws.String(fs.bucket),
		Prefix: aws.String(path),
	}

	// Create S3 service client
	svc := s3.NewFromConfig(fs.getConfig())

	return fs.doList(svc, input, fs.Prefix("/"), pattern)
}

func (fs *S3FileSysClient) doList(svc *s3.Client, input *s3.ListObjectsV2Input, urlPrefix string, pattern *glob.Glob) (nodes FileNodes, err error) {
	maxItems := lo.Ternary(recursiveLimit == 0, 10000, recursiveLimit)
	result, err := svc.ListObjectsV2(fs.Context().Ctx, input)
	if err != nil {
		err = g.Error(err, "Error with ListObjectsV2 for: %#v", input)
		return nodes, err
	}

	ts := fs.GetRefTs().Unix()

	for {

		for _, cp := range result.CommonPrefixes {
			nodes.Add(FileNode{URI: urlPrefix + *cp.Prefix, IsDir: true})
		}

		for _, obj := range result.Contents {
			node := FileNode{
				URI:     urlPrefix + *obj.Key,
				Updated: obj.LastModified.Unix(),
				Size:    cast.ToUint64(*obj.Size),
			}
			if obj.Owner != nil {
				node.Owner = *obj.Owner.DisplayName
			}

			nodes.AddWhere(pattern, ts, node)
			if len(nodes) >= maxItems {
				g.Warn("Limiting S3 list results at %d items. Set SLING_RECURSIVE_LIMIT to increase.", maxItems)
				return
			}
		}

		if *result.IsTruncated {
			input.ContinuationToken = result.NextContinuationToken
			result, err = svc.ListObjectsV2(fs.Context().Ctx, input)
			if err != nil {
				err = g.Error(err, "Error with ListObjectsV2 for: %#v", input)
				return nodes, err
			}
		} else {
			break
		}
	}

	return
}

func (fs *S3FileSysClient) GenerateS3PreSignedURL(s3URL string, dur time.Duration) (httpURL string, err error) {

	s3U, err := net.NewURL(s3URL)
	if err != nil {
		err = g.Error(err, "Could not parse s3 url")
		return
	}

	svc := s3.NewFromConfig(fs.getConfig())

	// Create a presign client
	presignClient := s3.NewPresignClient(svc)

	req, err := presignClient.PresignGetObject(fs.Context().Ctx, &s3.GetObjectInput{
		Bucket: aws.String(s3U.Hostname()),
		Key:    aws.String(strings.TrimPrefix(s3U.Path(), "/")),
	}, func(opts *s3.PresignOptions) {
		opts.Expires = dur
	})
	if err != nil {
		err = g.Error(err, "Could not request pre-signed s3 url")
		return
	}

	httpURL = req.URL

	return
}
