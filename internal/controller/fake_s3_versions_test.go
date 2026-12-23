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
	"encoding/xml"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

// fakeVersion is an older version of an object, or a delete marker.
type fakeVersion struct {
	key      string
	marker   bool
	modified time.Time
}

// versionsIgnored makes the fake answer a listing of versions like a store
// that does not know the parameter: with an ordinary listing.
const versionsIgnored = "ignored"

// deleteVersioned deletes every object under the prefix as a versioned bucket
// does: the object becomes an older version behind a delete marker.
func (f *fakeS3) deleteVersioned(prefix string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, key := range slices.Sorted(maps.Keys(f.objects)) {
		if strings.HasPrefix(key, prefix) {
			f.deleted = append(f.deleted,
				fakeVersion{key: key, marker: true, modified: time.Now()},
				fakeVersion{key: key, modified: f.objects[key].modified})
			delete(f.objects, key)
		}
	}
}

type listedVersion struct {
	XMLName      xml.Name
	Key          string `xml:"Key"`
	VersionID    string `xml:"VersionId"`
	IsLatest     bool   `xml:"IsLatest"`
	LastModified string `xml:"LastModified"`
}

type listVersionsResult struct {
	XMLName         xml.Name `xml:"ListVersionsResult"`
	Name            string   `xml:"Name"`
	Prefix          string   `xml:"Prefix"`
	KeyMarker       string   `xml:"KeyMarker"`
	VersionIDMarker string   `xml:"VersionIdMarker"`
	MaxKeys         int      `xml:"MaxKeys"`
	IsTruncated     bool     `xml:"IsTruncated"`
	Versions        []listedVersion
}

// serveVersions answers ListObjectVersions: current objects first, then what
// is left of deleted ones. It does not split the listing into pages.
func (f *fakeS3) serveVersions(w http.ResponseWriter, q url.Values) {
	w.Header().Set("Content-Type", "application/xml")
	switch f.versions {
	case "":
	case versionsIgnored:
		_, _ = fmt.Fprintf(w, xml.Header+`<ListBucketResult><Name>%s</Name><Prefix>%s</Prefix><Marker></Marker>`+
			`<MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>`, f.bucket, q.Get("prefix"))
		return
	default:
		writeS3Error(w, f.versions)
		return
	}

	out := listVersionsResult{Name: f.bucket, Prefix: q.Get("prefix"), MaxKeys: 1000}
	add := func(element, key string, latest bool, modified time.Time) {
		if strings.HasPrefix(key, out.Prefix) {
			out.Versions = append(out.Versions, listedVersion{
				XMLName: xml.Name{Local: element}, Key: key, VersionID: "null", IsLatest: latest,
				LastModified: modified.UTC().Format("2006-01-02T15:04:05.000Z"),
			})
		}
	}
	for _, key := range slices.Sorted(maps.Keys(f.objects)) {
		add("Version", key, true, f.objects[key].modified)
	}
	for _, v := range f.deleted {
		if v.marker {
			add("DeleteMarker", v.key, true, v.modified)
		} else {
			add("Version", v.key, false, v.modified)
		}
	}
	_, _ = fmt.Fprint(w, xml.Header)
	_ = xml.NewEncoder(w).Encode(out)
}
