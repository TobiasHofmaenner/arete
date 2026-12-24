/*
Copyright 2026 Tobias Hofmaenner.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"encoding/pem"
	"encoding/xml"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

// fakeS3 is a small in-memory S3 server for tests. It speaks just enough of
// the protocol for the calls arete makes (ListObjectsV2, GetObject, and the
// bucket's Object Lock and encryption configuration), so the tests exercise
// the real minio-go client, including its parsing of error responses.
//
// It serves one bucket. Requests are not authenticated.
type fakeS3 struct {
	mu      sync.Mutex
	bucket  string
	objects map[string]fakeObject

	// listErr maps a listing prefix to the S3 error code returned for
	// listings of exactly that prefix.
	listErr map[string]string
	// getErr maps an object key to the S3 error code returned for GETs.
	getErr map[string]string
	// bucketErr, when set, is returned for every request (for example
	// NoSuchBucket).
	bucketErr string

	// objectLock and encryption are "" (not configured), "enabled", or an
	// S3 error code to return instead.
	objectLock string
	encryption string

	// deleted holds what a versioned bucket keeps of deleted objects.
	deleted []fakeVersion
	// versions says how listings of object versions are answered: "" (they are
	// listed), versionsIgnored, or an S3 error code to return instead.
	versions string

	// recursiveLists counts the full walks of a prefix: listings without a
	// delimiter, each counted once however many pages it takes. Requests for
	// a single key are not walks.
	recursiveLists int
	// pageSize is the most keys one listing page returns, 1000 like S3 if 0.
	pageSize int
	// listedKeys counts the keys returned per listed prefix.
	listedKeys map[string]int
	// onWalk, when set, is called for every page of a full walk, before it is
	// answered and without holding the lock, so it can block.
	onWalk func(r *http.Request)
	// before, when set, runs ahead of every request, so a test can change the
	// store between two requests of the code under test. Set it while nothing
	// uses the store.
	before func(r *http.Request)
	// send, when set, writes the body of every answer. It can be slow or stop
	// before the end. Set it while nothing uses the store.
	send func(w http.ResponseWriter, r *http.Request, body []byte)

	srv *httptest.Server
}

type fakeObject struct {
	body     []byte
	modified time.Time
}

const fakeS3Bucket = "backups"

func newFakeS3(t testing.TB) *fakeS3 {
	t.Helper()
	f := newUnstartedFakeS3(t)
	f.srv.Start()
	return f
}

// newFakeS3TLS is newFakeS3 with an https:// endpoint, which the CRD requires
// and a repository needs to become Healthy. The minio client trusts the
// certificate through SSL_CERT_FILE, so the test cannot run in parallel with
// others.
func newFakeS3TLS(t testing.TB) *fakeS3 {
	t.Helper()
	f := newUnstartedFakeS3(t)
	f.srv.StartTLS()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: f.srv.Certificate().Raw})
	if err := os.WriteFile(ca, cert, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SSL_CERT_FILE", ca)
	return f
}

func newUnstartedFakeS3(t testing.TB) *fakeS3 {
	t.Helper()
	f := &fakeS3{
		bucket:  fakeS3Bucket,
		objects: map[string]fakeObject{},
		listErr: map[string]string{},
		getErr:  map[string]string{},

		listedKeys: map[string]int{},
	}
	f.srv = httptest.NewUnstartedServer(f)
	t.Cleanup(f.srv.Close)
	return f
}

// walks returns how many full walks were started so far.
func (f *fakeS3) walks() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.recursiveLists
}

func (f *fakeS3) setOnWalk(fn func(r *http.Request)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onWalk = fn
}

func (f *fakeS3) deleteAll() {
	f.mu.Lock()
	defer f.mu.Unlock()
	clear(f.objects)
}

// put stores an object under the given key.
func (f *fakeS3) put(key, body string, modified time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[key] = fakeObject{body: []byte(body), modified: modified}
}

// remove deletes every object whose key starts with the given prefix.
func (f *fakeS3) remove(prefix string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for key := range f.objects {
		if strings.HasPrefix(key, prefix) {
			delete(f.objects, key)
		}
	}
}

// spec returns a BackupRepositorySpec that points at this server.
func (f *fakeS3) spec(prefix string, format aretev1alpha1.BackupFormat) aretev1alpha1.BackupRepositorySpec {
	return aretev1alpha1.BackupRepositorySpec{
		Format: format,
		S3: aretev1alpha1.S3Source{
			Endpoint: f.srv.URL,
			Region:   "us-east-1",
			Bucket:   f.bucket,
			Prefix:   prefix,
		},
	}
}

// client returns a minio client talking to this server.
func (f *fakeS3) client(t *testing.T) *minio.Client {
	t.Helper()
	c, err := buildS3Client(f.spec("unused", aretev1alpha1.BackupFormatRestic).S3,
		S3Credentials{AccessKeyID: "test", SecretAccessKey: "test"})
	if err != nil {
		t.Fatalf("build client: %v", err)
	}
	return c
}

var s3StatusByCode = map[string]int{
	"AccessDenied":                http.StatusForbidden,
	"NoSuchBucket":                http.StatusNotFound,
	"NoSuchKey":                   http.StatusNotFound,
	s3CodeObjectLockNotConfigured: http.StatusNotFound,
	s3CodeEncryptionNotConfigured: http.StatusNotFound,
	"NotImplemented":              http.StatusNotImplemented,
}

func writeS3Error(w http.ResponseWriter, code string) {
	status, ok := s3StatusByCode[code]
	if !ok {
		status = http.StatusBadRequest
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?>`+
		`<Error><Code>%s</Code><Message>fake: %s</Message><RequestId>1</RequestId></Error>`, code, code)
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if f.send == nil {
		f.answer(w, r)
		return
	}
	whole := httptest.NewRecorder()
	f.answer(whole, r)
	maps.Copy(w.Header(), whole.Header())
	w.Header().Set("Content-Length", strconv.Itoa(whole.Body.Len()))
	w.WriteHeader(whole.Code)
	f.send(w, r, whole.Body.Bytes())
}

func (f *fakeS3) answer(w http.ResponseWriter, r *http.Request) {
	if f.before != nil {
		f.before(r)
	}
	f.mu.Lock()
	onWalk := f.onWalk
	f.mu.Unlock()
	if onWalk != nil && isWalk(r.URL.Query()) {
		onWalk(r)
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	bucket, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	if f.bucketErr != "" {
		writeS3Error(w, f.bucketErr)
		return
	}
	if bucket != f.bucket {
		writeS3Error(w, "NoSuchBucket")
		return
	}
	q := r.URL.Query()
	switch {
	case key == "" && q.Has("object-lock"):
		f.serveSetting(w, f.objectLock, s3CodeObjectLockNotConfigured,
			`<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled>`+
				`<Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Days>30</Days></DefaultRetention></Rule>`+
				`</ObjectLockConfiguration>`)
	case key == "" && q.Has("encryption"):
		f.serveSetting(w, f.encryption, s3CodeEncryptionNotConfigured,
			`<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault>`+
				`<SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule>`+
				`</ServerSideEncryptionConfiguration>`)
	case key == "" && q.Has("versions"):
		f.serveVersions(w, q)
	case key == "" && q.Get("list-type") == "2":
		f.serveList(w, q)
	case key != "" && (r.Method == http.MethodGet || r.Method == http.MethodHead):
		f.serveObject(w, r, key)
	default:
		writeS3Error(w, "NotImplemented")
	}
}

func (f *fakeS3) serveSetting(w http.ResponseWriter, state, notConfiguredCode, body string) {
	switch state {
	case "":
		writeS3Error(w, notConfiguredCode)
	case "enabled":
		w.Header().Set("Content-Type", "application/xml")
		_, _ = fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?>`+body)
	default:
		writeS3Error(w, state)
	}
}

type listBucketResult struct {
	XMLName               xml.Name       `xml:"ListBucketResult"`
	Name                  string         `xml:"Name"`
	Prefix                string         `xml:"Prefix"`
	Delimiter             string         `xml:"Delimiter,omitempty"`
	KeyCount              int            `xml:"KeyCount"`
	MaxKeys               int            `xml:"MaxKeys"`
	IsTruncated           bool           `xml:"IsTruncated"`
	NextContinuationToken string         `xml:"NextContinuationToken,omitempty"`
	Contents              []listContent  `xml:"Contents"`
	CommonPrefixes        []commonPrefix `xml:"CommonPrefixes"`
}

type listContent struct {
	Key          string `xml:"Key"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int    `xml:"Size"`
	StorageClass string `xml:"StorageClass"`
}

type commonPrefix struct {
	Prefix string `xml:"Prefix"`
}

// isWalk reports whether the request is part of a full walk: a listing
// without a delimiter that does not ask for a single key.
func isWalk(q url.Values) bool {
	return q.Get("list-type") == "2" && q.Get("delimiter") == "" && q.Get("max-keys") != "1"
}

func (f *fakeS3) serveList(w http.ResponseWriter, q url.Values) {
	prefix, delimiter, token := q.Get("prefix"), q.Get("delimiter"), q.Get("continuation-token")
	if code, ok := f.listErr[prefix]; ok {
		writeS3Error(w, code)
		return
	}
	if isWalk(q) && token == "" {
		f.recursiveLists++
	}
	page := 1000
	if f.pageSize > 0 {
		page = f.pageSize
	}
	if n, err := strconv.Atoi(q.Get("max-keys")); err == nil {
		page = min(page, n)
	}
	// The continuation token is the last key of the previous page.
	after := max(q.Get("start-after"), token)
	keys := make([]string, 0, len(f.objects))
	for k := range f.objects {
		if strings.HasPrefix(k, prefix) && k > after {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)

	out := listBucketResult{Name: f.bucket, Prefix: prefix, Delimiter: delimiter, MaxKeys: page}
	seen := map[string]bool{}
	last := ""
	for _, k := range keys {
		if len(out.Contents)+len(out.CommonPrefixes) == page && !seen[commonPrefixOf(k, prefix, delimiter)] {
			out.IsTruncated, out.NextContinuationToken = true, last
			break
		}
		last = k
		if p := commonPrefixOf(k, prefix, delimiter); p != "" {
			if !seen[p] {
				seen[p] = true
				out.CommonPrefixes = append(out.CommonPrefixes, commonPrefix{Prefix: p})
			}
			continue
		}
		o := f.objects[k]
		out.Contents = append(out.Contents, listContent{
			Key:          k,
			LastModified: o.modified.UTC().Format("2006-01-02T15:04:05.000Z"),
			ETag:         `"etag"`,
			Size:         len(o.body),
			StorageClass: "STANDARD",
		})
	}
	out.KeyCount = len(out.Contents) + len(out.CommonPrefixes)
	f.listedKeys[prefix] += out.KeyCount
	w.Header().Set("Content-Type", "application/xml")
	_, _ = fmt.Fprint(w, xml.Header)
	_ = xml.NewEncoder(w).Encode(out)
}

// commonPrefixOf returns the common prefix that a listing reports instead of
// key, or "" when it reports the key itself.
func commonPrefixOf(key, prefix, delimiter string) string {
	if delimiter == "" {
		return ""
	}
	dir, _, found := strings.Cut(strings.TrimPrefix(key, prefix), delimiter)
	if !found {
		return ""
	}
	return prefix + dir + delimiter
}

func (f *fakeS3) serveObject(w http.ResponseWriter, r *http.Request, key string) {
	if code, ok := f.getErr[key]; ok {
		writeS3Error(w, code)
		return
	}
	o, ok := f.objects[key]
	if !ok {
		writeS3Error(w, "NoSuchKey")
		return
	}
	w.Header().Set("ETag", `"etag"`)
	w.Header().Set("Content-Type", "application/octet-stream")
	http.ServeContent(w, r, "", o.modified, strings.NewReader(string(o.body)))
}
