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
	"hash/fnv"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/minio/minio-go/v7"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

// This file holds the full listing: the walk over every object of a
// repository. It is by far the heaviest load arete puts on a store, so
//
//   - one repository at a time is listed, in the order in which they asked
//     (listingQueue). The check of the newest wal-g base backup, whose listing
//     can be nearly as long, takes part in this (probeWalg),
//   - every repository has its own fixed point in the interval at which its
//     listing comes due (nextInventory),
//   - one walk serves both consumers, the inventory and the WAL sample of E3
//     (walkRepository).

// inventoryTimeout bounds one full listing. Together with walgCheckTimeout it
// is how long a large repository can keep the others waiting. A store that
// stops answering is given up after storeSilence.
const inventoryTimeout = 10 * time.Minute

// inventoryRetryInterval is how long arete waits before listing a repository
// again after a failed listing, unless the regular interval is shorter.
const inventoryRetryInterval = time.Hour

var (
	// errListingQueued says that the repository has to wait for its turn. It
	// keeps its place and is reconciled again when the turn comes.
	errListingQueued = errors.New("waiting for the full listing of another repository to finish")

	// errListingHeldBack says that the last listing failed a short while ago.
	errListingHeldBack = errors.New("the last full listing failed; waiting before the next attempt")
)

// listingQueue lets one repository at a time be listed in full, first come,
// first served. Nobody blocks in it: whoever has to wait is told so and is
// woken through a reconcile request. The zero value is ready to use.
type listingQueue struct {
	mu      sync.Mutex
	running string   // the repository being listed, "" if none
	waiting []string // in order of arrival

	// wake carries the next repository to the controller's work queue. Nil
	// outside a running manager.
	wake chan event.GenericEvent
}

// start reports whether the named repository may be listed now, which stays
// true until leave. If not, the repository is in the line afterwards. A true
// must be followed by leave.
func (q *listingQueue) start(name string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.running == name {
		return true
	}
	if !slices.Contains(q.waiting, name) {
		q.waiting = append(q.waiting, name)
	}
	if q.running != "" || q.waiting[0] != name {
		return false
	}
	q.running = name
	q.waiting = q.waiting[1:]
	return true
}

// leave ends the listing of the named repository or gives up its place in the
// line, and wakes the next one if that clears the way. It does nothing for a
// repository that neither runs nor waits.
func (q *listingQueue) leave(name string) {
	q.mu.Lock()
	defer q.mu.Unlock()

	clearsTheWay := q.running == name || (len(q.waiting) > 0 && q.waiting[0] == name)
	if q.running == name {
		q.running = ""
	}
	q.waiting = slices.DeleteFunc(q.waiting, func(n string) bool { return n == name })
	if !clearsTheWay || q.running != "" || len(q.waiting) == 0 {
		return
	}

	wakeUp(q.wake, q.waiting[0])
}

// wakeUp asks for a reconcile of the named repository. It never blocks: when
// the channel is full, the repository still gets its turn, on its next regular
// probe.
func wakeUp(wake chan<- event.GenericEvent, name string) {
	br := &aretev1alpha1.BackupRepository{ObjectMeta: metav1.ObjectMeta{Name: name}}
	select {
	case wake <- event.GenericEvent{Object: br}:
	default:
	}
}

// lastListing is the outcome of the latest full listing of a repository.
type lastListing struct {
	at         time.Time
	failed     bool
	generation int64
}

// inventoryDue reports whether the repository has to be listed again.
// known is the inventory in status, nil if there is none for this location.
//
// "No objects" is always checked again. It costs a single request (see
// listRepository) and is the one number that decides whether something may be
// initialised from scratch.
func (r *BackupRepositoryReconciler) inventoryDue(
	br *aretev1alpha1.BackupRepository, known *aretev1alpha1.InventoryStatus, now time.Time,
) bool {
	if known == nil || known.ObjectCount == 0 {
		return true
	}
	var taken time.Time
	if known.ObservedAt != nil {
		taken = known.ObservedAt.Time
	} else {
		// Recorded by an older version, or the installed CRD is older than
		// the controller and the API server drops the field. In the second
		// case only this process knows, and must not list on every probe.
		v, ok := r.lastListings.Load(br.Name)
		if !ok || v.(lastListing).failed {
			return true
		}
		taken = v.(lastListing).at.Round(0) // the wall clock, like the time in status
	}
	if forceTimestampInFuture(taken, now) {
		return true // the clock was set back since
	}
	return !now.Before(nextInventory(br.Name, br.Spec.MetadataValidationInterval.Duration, taken))
}

// nextInventory returns when a repository listed at last is due again.
//
// Every repository has a fixed point in the interval, derived from its name,
// so repositories that were listed one after the other (after a first start,
// for example) do not stay together. The result is the first such point at
// least half an interval after last. Listings are therefore one interval
// apart, except once after a listing that ran at another time (first start,
// changed location, E3 sample): then it is between half and one and a half.
func nextInventory(name string, interval time.Duration, last time.Time) time.Time {
	if interval <= 0 { // the CRD requires at least an hour
		return last
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(name))
	// 32 bits of milliseconds are 49 days, far more than an interval.
	offset := time.Duration(h.Sum32()) * time.Millisecond % interval

	earliest := last.Add(interval / 2)
	next := earliest.Truncate(interval).Add(offset)
	if next.Before(earliest) {
		next = next.Add(interval)
	}
	return next
}

// fullListing is what one walk over a repository yields.
type fullListing struct {
	inventory *aretev1alpha1.InventoryStatus

	// walSample holds randomly chosen WAL segments, as many as E3 is to
	// retrieve, or all of them if there are fewer. wal-g only.
	walSample []walgSample
}

// listRepository lists the repository in full if it is its turn, and returns
// errListingQueued or errListingHeldBack if it is not.
//
// known is the inventory in status and due says whether it has to be taken
// again; if not, only E3 asks. p.InventoryObsolete is set when known turns out
// to be wrong. A failure older than forceTS, the time of a force-revalidate
// annotation, does not hold the listing back.
//
// The turn ends when Reconcile returns, on every path.
func (r *BackupRepositoryReconciler) listRepository(
	ctx context.Context, br *aretev1alpha1.BackupRepository, creds S3Credentials,
	known *aretev1alpha1.InventoryStatus, due bool, p *probeResult, forceTS time.Time,
) (*fullListing, error) {
	log := logf.FromContext(ctx)
	if !p.Reachable {
		return nil, errors.New("the store is not reachable")
	}
	client, err := buildS3Client(br.Spec.S3, creds)
	if err != nil {
		return nil, err
	}

	// If nothing is known to be there, ask for a single object first. A
	// listing that ends without one is complete, so an empty repository needs
	// no turn: a new database does not wait for unrelated listings. If there
	// is an object, "no objects" must not stay in status while this
	// repository waits.
	if known == nil || known.ObjectCount == 0 {
		found, err := holdsObjects(ctx, client, br.Spec.S3.Bucket, br.Spec.S3.Prefix+"/")
		if err != nil {
			log.Error(err, "could not check whether the repository is empty")
			return nil, err
		}
		if !found {
			return &fullListing{inventory: newInventory()}, nil
		}
		p.InventoryObsolete = true
	}
	// E3 stays due as long as there is nothing to sample. That must not walk
	// the repository on every probe.
	if !due {
		found, err := holdsObjects(ctx, client, br.Spec.S3.Bucket, br.Spec.S3.Prefix+"/"+walgWALDir)
		if err != nil {
			return nil, err
		}
		if !found {
			return &fullListing{inventory: known}, nil
		}
	}

	if v, ok := r.lastListings.Load(br.Name); ok && v.(lastListing).failed {
		last := v.(lastListing)
		wait := min(inventoryRetryInterval, br.Spec.MetadataValidationInterval.Duration)
		if last.generation == br.Generation && !forceTS.After(last.at) && time.Since(last.at) < wait {
			return nil, errListingHeldBack
		}
	}
	if !r.listings.start(br.Name) {
		log.Info("full listing is due; waiting for its turn")
		return nil, errListingQueued
	}

	l, err := walkRepository(ctx, client, br.Spec)
	r.lastListings.Store(br.Name, lastListing{at: time.Now(), failed: err != nil, generation: br.Generation})
	if err != nil {
		log.Error(err, "full listing failed; keeping the previous inventory")
		return nil, err
	}
	return l, nil
}

// holdsObjects reports whether there is at least one object under the prefix.
func holdsObjects(ctx context.Context, client *minio.Client, bucket, prefix string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, smallReadTimeout)
	defer cancel()
	for _, err := range listObjects(ctx, client, bucket, minio.ListObjectsOptions{
		Prefix:    prefix,
		Recursive: true,
		MaxKeys:   1,
	}) {
		return err == nil, err
	}
	return false, nil
}

// walkRepository lists every object under the prefix once. From that it
// computes the inventory and, for wal-g, draws the sample E3 retrieves.
//
// The sample is drawn while walking (reservoir sampling), so every segment
// has the same chance, however old it is, and only the sample is kept in
// memory. Reading a part of the listing instead would not be fair: WAL
// segment names cannot be enumerated without knowing the segment size, and
// after a gap (an old base backup kept with its WAL, a timeline switch) "the
// next segment after a random name" prefers the segments behind the gap.
func walkRepository(
	ctx context.Context, client *minio.Client, spec aretev1alpha1.BackupRepositorySpec,
) (*fullListing, error) {
	ctx, cancel := context.WithTimeout(ctx, inventoryTimeout)
	defer cancel()

	sampleSize := 0
	if spec.Format == aretev1alpha1.BackupFormatWalg && spec.SampledRetrievalObjects != nil {
		sampleSize = int(*spec.SampledRetrievalObjects)
	}
	walPrefix := spec.S3.Prefix + "/" + walgWALDir

	var (
		sample         []walgSample
		last           walgSegment
		segments       int
		bytes          int64
		oldest, newest time.Time
	)
	inv := newInventory()
	for obj, err := range listObjects(ctx, client, spec.S3.Bucket, minio.ListObjectsOptions{
		Prefix:    spec.S3.Prefix + "/",
		Recursive: true,
	}) {
		if err != nil {
			// What was counted until here is not the repository.
			return nil, fmt.Errorf("listing stopped after %d objects: %w", inv.ObjectCount, err)
		}
		inv.ObjectCount++
		bytes += obj.Size
		if inv.ObjectCount == 1 || obj.LastModified.Before(oldest) {
			oldest = obj.LastModified
		}
		if inv.ObjectCount == 1 || obj.LastModified.After(newest) {
			newest = obj.LastModified
		}
		if sampleSize == 0 {
			continue
		}
		// In name order, so the first segment seen of a timeline is its lowest,
		// and the same segment with a second suffix follows directly.
		if seg, ok := parseWalgSegment(strings.TrimPrefix(obj.Key, walPrefix)); ok && seg != last {
			s := walgSample{walgSegment: seg, first: seg.timeline != last.timeline}
			last = seg
			segments++
			if len(sample) < sampleSize {
				sample = append(sample, s)
			} else if i := rand.IntN(segments); i < sampleSize {
				sample[i] = s
			}
		}
	}

	inv.TotalBytes = *resource.NewQuantity(bytes, resource.BinarySI)
	if inv.ObjectCount > 0 {
		inv.OldestObject = &metav1.Time{Time: oldest}
		inv.NewestObject = &metav1.Time{Time: newest}
	}
	inv.ObservedAt = new(metav1.Now())
	// A fixed order makes the Job's command line readable.
	slices.SortFunc(sample, func(a, b walgSample) int { return strings.Compare(a.String(), b.String()) })
	return &fullListing{inventory: inv, walSample: sample}, nil
}

// newInventory returns the inventory of an empty repository, taken now.
func newInventory() *aretev1alpha1.InventoryStatus {
	return &aretev1alpha1.InventoryStatus{
		TotalBytes: *resource.NewQuantity(0, resource.BinarySI),
		ObservedAt: new(metav1.Now()),
	}
}
