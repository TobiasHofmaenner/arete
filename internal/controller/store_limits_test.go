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
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

// The tests in this file pin that a store which stops answering ends as a
// visible failure to read, within one probe, and holds up nothing else.

// setLimits shortens the limits on reads from the store for one test.
func setLimits(t *testing.T, silence, smallRead time.Duration) {
	t.Helper()
	oldSilence, oldSmallRead := storeSilence, smallReadTimeout
	storeSilence, smallReadTimeout = silence, smallRead
	t.Cleanup(func() { storeSilence, smallReadTimeout = oldSilence, oldSmallRead })
}

// stall makes the store stop in the middle of its answers to the matching
// requests. The connection stays open until the client gives up.
func (f *fakeS3) stall(match func(r *http.Request) bool) {
	f.send = func(w http.ResponseWriter, r *http.Request, body []byte) {
		if !match(r) {
			_, _ = w.Write(body)
			return
		}
		_, _ = w.Write(body[:len(body)/2])
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}
}

func lists(prefix, delimiter string) func(r *http.Request) bool {
	return func(r *http.Request) bool {
		q := r.URL.Query()
		return q.Get("list-type") == "2" && q.Get("prefix") == prefix && q.Get("delimiter") == delimiter
	}
}

func gets(suffix string) func(r *http.Request) bool {
	return func(r *http.Request) bool { return strings.HasSuffix(r.URL.Path, suffix) }
}

// Every read of a reconcile is stalled once, of a repository that was healthy
// until then.
func TestReconcile_StoreStalls(t *testing.T) {
	const enough = 20 * time.Second // far more than the limits set below
	cases := []struct {
		name      string
		stalls    func(r *http.Request) bool
		condition string // reports it
		status    metav1.ConditionStatus
	}{
		{"reachability", lists(walgPrefix+"/", "/"), aretev1alpha1.ConditionReachable, condIsFalse},
		{"list of the base backups", lists(walgPrefix+"/basebackups_005/", "/"), aretev1alpha1.ConditionBackupCurrent, condIsUnknown},
		{"sentinel", gets("_backup_stop_sentinel.json"), aretev1alpha1.ConditionBackupCurrent, condIsUnknown},
		{"files_metadata.json", gets("/files_metadata.json"), aretev1alpha1.ConditionBackupComplete, condIsUnknown},
		{"list of the WAL", lists(walgPrefix+"/wal_005/", "/"), aretev1alpha1.ConditionBackupComplete, condIsUnknown},
		// The inventory keeps its age, and AreteInventoryOutdated reports that.
		{"full listing", lists(walgPrefix+"/", ""), "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			w := walgRepo{newFakeS3TLS(t), t}
			w.backup(1, 5, 7, now.Add(-3*time.Hour), "")
			w.wal(1, 5, 20, now.Add(-2*time.Hour))
			br := w.walgBR()
			br.Status.ObservedGeneration, br.Status.ObservedLocation = 1, repositoryLocation(br.Spec)
			br.Status.VerifiedLastValidationAt = mtime(now)
			br.Status.Conditions = []metav1.Condition{cond(aretev1alpha1.ConditionMetadataValid, condIsTrue)}
			r := startController(t, br)
			if got := probe(t.Context(), t, r, br.Name); condStatus(got, aretev1alpha1.ConditionHealthy) != condIsTrue {
				t.Fatalf("precondition: the repository is healthy, got %+v", find(got, aretev1alpha1.ConditionHealthy))
			}

			// Everything is due: the check of the backup and the inventory.
			got := probe(t.Context(), t, r, br.Name)
			taken := now.Add(-10 * time.Hour).Truncate(time.Second)
			got.Status.ObservedInventory.ObservedAt = mtime(taken)
			if err := r.Status().Update(t.Context(), got); err != nil {
				t.Fatal(err)
			}
			r.walgChecks.Clear()
			setLimits(t, time.Second, time.Second)
			stalled := false
			w.stall(func(req *http.Request) bool {
				if !tc.stalls(req) {
					return false
				}
				stalled = true
				r.listings.start(someoneElse) // stands in the line behind this repository
				return true
			})

			ctx, cancel := context.WithTimeout(t.Context(), enough)
			defer cancel()
			got = probe(ctx, t, r, br.Name)
			if ctx.Err() != nil {
				t.Fatalf("the worker was still blocked after %s", enough)
			}
			if !stalled {
				t.Fatal("the request under test was not made")
			}
			if tc.condition != "" {
				if c := find(got, tc.condition); c == nil || c.Status != tc.status || !strings.Contains(c.Message, "the store sent nothing for 1s") &&
					!strings.Contains(c.Message, context.DeadlineExceeded.Error()) {
					t.Errorf("%s = %+v, want %s because the store did not answer", tc.condition, c, tc.status)
				}
				if s := condStatus(got, aretev1alpha1.ConditionHealthy); s == condIsTrue {
					t.Error("still healthy although the store does not answer")
				}
				if s := deriveBRState(got); s != brStateDegraded {
					t.Errorf("state = %s, want %s: the store is not known to be empty", s, brStateDegraded)
				}
			}
			if inv := got.Status.ObservedInventory; tc.condition == "" && (inv == nil || !inv.ObservedAt.Time.Equal(taken)) {
				t.Errorf("a listing without an end changed the inventory: %+v", inv)
			}
			if !r.listings.start(someoneElse) || len(r.queue.starting) != 0 {
				t.Errorf("the line is still blocked: running %q, starting %v", r.listings.running, r.queue.starting)
			}
			r.listings.leave(someoneElse)

			w.send = nil
			if got = probe(t.Context(), t, r, br.Name); condStatus(got, aretev1alpha1.ConditionHealthy) != condIsTrue {
				t.Errorf("the store answers again, but Healthy = %+v", find(got, aretev1alpha1.ConditionHealthy))
			}
		})
	}
}

// reads are the two ways to read from the store that have no short limit of
// their own.
func (f *fakeS3) reads(t *testing.T) map[string]func(ctx context.Context) error {
	client := f.client(t)
	return map[string]func(ctx context.Context) error{
		"listing": func(ctx context.Context) error {
			for _, err := range listObjects(ctx, client, f.bucket, minio.ListObjectsOptions{Prefix: "data/", Recursive: true}) {
				if err != nil {
					return err
				}
			}
			return nil
		},
		"download": func(ctx context.Context) error {
			return readObject(ctx, client, f.bucket, "large", func(r io.Reader) error {
				_, err := io.Copy(io.Discard, r)
				return err
			})
		},
	}
}

func TestStoreSilence(t *testing.T) {
	const pages = 12
	newStore := func(t *testing.T) *fakeS3 {
		f := newFakeS3(t)
		f.pageSize = 1
		for i := range pages {
			f.put(fmt.Sprintf("data/%02d", i), "x", t0)
		}
		f.put("large", strings.Repeat("x", 1<<20), t0)
		return f
	}
	wantSilence := func(t *testing.T, read func(ctx context.Context) error) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		if err := read(ctx); err == nil || !strings.Contains(err.Error(), "the store sent nothing for 500ms") {
			t.Errorf("err = %v, want the silence of the store as the reason", err)
		}
	}

	for name := range newStore(t).reads(t) {
		t.Run(name+" stops in the middle of an answer", func(t *testing.T) {
			setLimits(t, 500*time.Millisecond, time.Minute)
			f := newStore(t)
			requests := 0
			f.stall(func(*http.Request) bool { requests++; return name == "download" || requests == 3 })
			wantSilence(t, f.reads(t)[name])
		})
		t.Run(name+" gets no answer at all", func(t *testing.T) {
			setLimits(t, 500*time.Millisecond, time.Minute)
			f := newStore(t)
			f.before = func(r *http.Request) { <-r.Context().Done() }
			wantSilence(t, f.reads(t)[name])
		})
		// A large repository or a slow line is no fault.
		t.Run(name+" is slow but goes on", func(t *testing.T) {
			setLimits(t, time.Second, time.Minute)
			f := newStore(t)
			f.send = func(w http.ResponseWriter, _ *http.Request, body []byte) {
				parts := 1
				if len(body) >= 1<<20 {
					parts = pages
				}
				for i := range parts {
					time.Sleep(120 * time.Millisecond)
					_, _ = w.Write(body[i*len(body)/parts : (i+1)*len(body)/parts])
					w.(http.Flusher).Flush()
				}
			}
			began := time.Now()
			if err := f.reads(t)[name](t.Context()); err != nil {
				t.Errorf("given up after %s: %v", time.Since(began), err)
			}
			if d := time.Since(began); d < storeSilence {
				t.Errorf("done after %s; the test proves nothing", d)
			}
		})
	}
}

// A store that sends a byte from time to time is never silent.
func TestGetObjectBody_TotalTime(t *testing.T) {
	setLimits(t, time.Minute, 500*time.Millisecond)
	f := newFakeS3(t)
	f.put("sentinel", strings.Repeat("x", 200), t0)
	f.send = func(w http.ResponseWriter, r *http.Request, body []byte) {
		for i := range body {
			_, _ = w.Write(body[i : i+1])
			w.(http.Flusher).Flush()
			select {
			case <-time.After(100 * time.Millisecond):
			case <-r.Context().Done():
				return
			}
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if body, err := getObjectBody(ctx, f.client(t), f.bucket, "sentinel"); !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Errorf("read %d of 200 bytes, err = %v, own limit reached = %v", len(body), err, ctx.Err() == nil)
	}
}

// The time of the newest restic snapshot must not come from half a listing:
// it would be too old, or missing, which means "no backup". minio-go reports
// no error when the context ends between two pages, so the moment is varied.
func TestResticSnapshots_InterruptedIsAnError(t *testing.T) {
	f := newFakeS3(t)
	f.pageSize = 1
	for i := range 20 {
		f.put(fmt.Sprintf("%s/snapshots/%02d", testPrefix, i), "x", t0.Add(time.Duration(i)*time.Hour))
	}
	newest := t0.Add(19 * time.Hour)
	client, spec := f.client(t), f.spec(testPrefix, aretev1alpha1.BackupFormatRestic)

	interrupted := 0
	for range 200 {
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(time.Duration(rand.IntN(3000))*time.Microsecond, cancel)
		var p probeResult
		err := readResticLatestSnapshotTime(ctx, client, spec, &p)
		cancel()
		at := p.LastSuccessfulBackup
		if err != nil {
			interrupted++
		} else if at == nil || !at.Time.Equal(newest) {
			t.Fatalf("newest snapshot = %v from an unfinished listing, want %v or an error", at, newest)
		}
	}
	if interrupted == 0 {
		t.Fatal("no listing was cut off; the test proves nothing")
	}
}

// The log of a validator is read through the node it ran on, and that may be
// gone. The result of the Job does not depend on it.
func TestReadJobOutput_NodeDoesNotAnswer(t *testing.T) {
	old := podLogTimeout
	podLogTimeout = 500 * time.Millisecond
	t.Cleanup(func() { podLogTimeout = old })
	br := jobTestRepository()
	job := failedJobWithLimit(labelLevelE2, br)
	r := jobTestReconciler(t, job, killedPod(job, "Error"))
	r.PodLogs = func(ctx context.Context, _, _ string, _ int64) (io.ReadCloser, error) {
		return io.NopCloser(readerFunc(func([]byte) (int, error) {
			<-ctx.Done()
			return 0, ctx.Err()
		})), nil
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if out := r.readJobOutput(ctx, job); ctx.Err() != nil || out == "" {
		t.Errorf("the reconcile was blocked until its context ended; output %q", out)
	}
}

// The outer limits. A reconcile that ran into its own could not write to
// status any more, so the one on reads from the store has to come first.
func TestReconcileTimeouts(t *testing.T) {
	if limit := repositoryControllerOptions().ReconciliationTimeout; limit < storeTimeout+time.Minute {
		t.Errorf("a reconcile ends after %s, reads from the store after %s", limit, storeTimeout)
	}
	if storeTimeout < inventoryTimeout+walgCheckTimeout {
		t.Errorf("the reads of one reconcile end after %s, before a full listing and the check of a backup can", storeTimeout)
	}
	if ControllerOptions().ReconciliationTimeout <= 0 {
		t.Error("the other controllers have no limit")
	}
}
