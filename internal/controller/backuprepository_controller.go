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
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
	aretemetrics "github.com/TobiasHofmaenner/arete/internal/metrics"
)

// ErrCredentialsSecretNotFound is the sentinel returned by
// resolveCredentials when the referenced Secret does not exist. The
// Reconcile loop treats this case specially: a brief gap (e.g. while the
// Secret's namespace is being recreated) is tolerated
// for credentialsTransientTolerance before any condition flips.
var ErrCredentialsSecretNotFound = errors.New("credentials secret not found")

// errCredentialsSecretUnreadable is returned when reading the Secret failed
// for any other reason, for example because the API server did not answer. The
// Secret is read from the API server each time (see ClientOptions), so this
// can happen in every reconcile and is tolerated like a missing Secret.
var errCredentialsSecretUnreadable = errors.New("credentials secret could not be read")

// credentialsTransientTolerance bounds how long we wait for a missing
// Secret to reappear before declaring the BR un-Reachable. Exists so that
// recreating the Secret's namespace doesn't take down the BR (and via the
// BRC, all dependent resources). A deployment tool recreates a Secret
// within seconds, and 60s is no longer than the shortest probeInterval.
// Status conditions are NOT touched within this window: the BR shows last
// known-good values.
const credentialsTransientTolerance = 60 * time.Second

// credentialsTransientRequeue is the requeue interval used while we're
// waiting for the Secret to reappear. Short enough that recovery is
// quick, long enough to avoid hot-looping.
const credentialsTransientRequeue = 30 * time.Second

// ValidatorImages holds the per-format validator container image
// references the controller passes to Jobs it spawns for E2-E4. Pinned per
// arete release via the Helm chart, to a current version: a repository that a
// newer tool can no longer read is then noticed here, before the producer is
// upgraded.
type ValidatorImages struct {
	Walg   string
	Restic string
}

// BackupRepositoryReconciler reconciles a BackupRepository object
type BackupRepositoryReconciler struct {
	client.Client
	Scheme          *runtime.Scheme
	ValidatorImages ValidatorImages
	// APIReader reads from the API server, past the cache, see liveReader.
	// When nil, Client is used.
	APIReader client.Reader
	// MaxConcurrentValidations is how many validation Jobs may run in the
	// cluster at the same time. Zero means DefaultMaxConcurrentValidations.
	MaxConcurrentValidations int
	// JobResources are the resource requests and limits of every validator
	// container.
	JobResources corev1.ResourceRequirements
	// PodLogs streams logs from a pod (injected at startup, so tests can
	// replace it). Optional; when nil, MetadataValid messages omit the
	// validator's stderr.
	PodLogs PodLogStreamer
	// Recorder emits Kubernetes Events. When nil, none are emitted.
	Recorder events.EventRecorder

	// credsTransient tracks when each BR first saw its credentials
	// Secret missing. Populated on first NotFound, cleared on successful
	// resolveCredentials. Lives in memory: lost on controller restart,
	// which is acceptable — restart already triggers a full re-reconcile
	// of every BR. Keyed by NamespacedName, value is time.Time.
	credsTransient sync.Map

	// listings lets one repository at a time be listed in full.
	listings listingQueue

	// lastListings records, per BR name, how the latest full listing ended
	// (value: lastListing), so that a failed one is not repeated on every
	// probe. In memory only: after a restart it is tried again. When a
	// successful one was made is in status.observedInventory.
	lastListings sync.Map

	// unusedListings holds, per BR name, the listing of a wal-g repository made
	// for an E3 Job that could not be created (value: unusedListing).
	unusedListings sync.Map

	// walgChecks holds, per BR name, the last completeness check of a wal-g
	// repository (value: walgCheck). In memory only: after a restart every
	// repository is checked again when its turn comes.
	walgChecks sync.Map

	// queue orders the repositories that wait for a validation slot.
	queue validationQueue

	// legacyClaimsChecked records, per BR name, that removeLegacyE4Claim has
	// looked for a volume of an earlier version since the start.
	legacyClaimsChecked sync.Map
}

// What each permission is for. rbac_test.go runs the manager with exactly
// these rules and fails when one is missing or unused.
//
//   - backuprepositories patch: remove the force-e4 annotation once honoured.
//   - backuprepositories/finalizers update: never written, but the API server
//     asks for it when a Job is created with an owner reference that blocks
//     the owner's deletion (admission plugin
//     OwnerReferencesPermissionEnforcement).
//   - secrets get: read the credentials. list and watch: metadata only, to
//     react to a rotation.
//   - pods list and pods/log get: read a finished validator's result, and why
//     one does not start.
//   - events list: the same, for causes that appear nowhere else.
//   - events.k8s.io events create and patch: report changes as Events.
//   - persistentvolumeclaims get and delete: remove the volume an earlier
//     version kept per repository (removeLegacyE4Claim).
//
// +kubebuilder:rbac:groups=arete.arete.io,resources=backuprepositories,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=arete.arete.io,resources=backuprepositories/status,verbs=patch
// +kubebuilder:rbac:groups=arete.arete.io,resources=backuprepositories/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=list;watch;create
// +kubebuilder:rbac:groups="",resources=pods,verbs=list
// +kubebuilder:rbac:groups="",resources=pods/log,verbs=get
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;delete
// +kubebuilder:rbac:groups="",resources=events,verbs=list
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *BackupRepositoryReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// A repository that does not end this reconcile waiting for a long listing
	// ends its turn or gives up its place in the line. One that was deleted,
	// became unreachable or is no longer due can therefore not block others.
	waiting := false
	defer func() {
		if !waiting {
			r.listings.leave(req.Name)
		}
	}()

	// Read past the cache. An event of the Job can arrive before the status that
	// was written for it: the same Job would then be read, counted and reported
	// a second time, and old conditions would be written back.
	var br aretev1alpha1.BackupRepository
	if err := r.liveReader().Get(ctx, req.NamespacedName, &br); err != nil {
		if apierrors.IsNotFound(err) {
			// BR deleted: drop in-memory state and its metric series, so a
			// deleted repository does not keep reporting its last values.
			r.credsTransient.Delete(req.NamespacedName)
			r.lastListings.Delete(req.Name)
			r.unusedListings.Delete(req.Name)
			r.walgChecks.Delete(req.Name)
			r.legacyClaimsChecked.Delete(req.Name)
			r.queue.leave(req.Name)
			aretemetrics.DeleteRepository(req.Name)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// before is what the status holds in the API server. Everything below
	// changes br.Status in memory; writeStatus patches the difference.
	before := br.DeepCopy()
	adoptSuccessTimes(&br)
	if note := discardObsoleteResults(&br, time.Now()); note != "" {
		// Write this at once: probing the new location can take minutes, and
		// until then the status would describe the old one.
		if err := r.announceLocationChange(ctx, before, &br, note); err != nil {
			return ctrl.Result{}, err
		}
		before = br.DeepCopy()
	}
	recordKnownBackup(&br, false)

	creds, err := resolveCredentials(ctx, r.Client, &br)
	if err != nil {
		// It cannot validate now, so it must not hold up the queue.
		r.queue.leave(req.Name)

		// Special-case "Secret transiently missing" so a brief gap (a
		// few seconds while the Secret's namespace is being torn down
		// and recreated) doesn't flip the BR's status to
		// degraded — which would in turn make every dependent BRC flip
		// its decision and tear apart the recovery path itself. The same
		// goes for an API server that does not answer the read for a
		// moment. Any other credential error (missing keys) is reported
		// immediately.
		if errors.Is(err, ErrCredentialsSecretNotFound) || errors.Is(err, errCredentialsSecretUnreadable) {
			firstSeen, _ := r.credsTransient.LoadOrStore(req.NamespacedName, time.Now())
			elapsed := time.Since(firstSeen.(time.Time))
			if elapsed < credentialsTransientTolerance {
				log.Info("credentials transiently unavailable; preserving status",
					"cause", err.Error(),
					"elapsed", elapsed,
					"tolerance", credentialsTransientTolerance)
				return ctrl.Result{RequeueAfter: credentialsTransientRequeue}, nil
			}
			log.Info("credentials unavailable beyond tolerance; flipping status",
				"elapsed", elapsed, "err", err)
		}
		return r.recordCredentialsFailure(ctx, before, &br, err)
	}

	// Credentials OK — drop any tolerance counter for this BR.
	r.credsTransient.Delete(req.NamespacedName)

	// Resolve operator-driven force-revalidate. The `force` flag is
	// then narrowed per level: each level honors the annotation
	// exactly once (via the verifiedLast{Validation,SampledRetrieval}At
	// > forceTS check below), so a single annotation walks E2 → E3
	// across reconciles rather than firing the same level repeatedly.
	forceTS, force := r.resolveForceRevalidate(&br, log)

	// Per-level force gates. e2/e3 ForceNeeded is true when the
	// operator wants this level re-validated AND that hasn't yet
	// happened post-annotation. Avoids re-firing levels every cycle
	// while the broader force annotation is still "live" (i.e.,
	// before applyStatus has bumped status.lastForceRevalidatedAt).
	var e2ForceNeeded, e3ForceNeeded bool
	if force {
		e2ForceNeeded = !levelVerifiedAfter(br.Status.VerifiedLastValidationAt, forceTS)
		if br.Spec.SampledRetrievalInterval != nil {
			e3ForceNeeded = !levelVerifiedAfter(br.Status.VerifiedLastSampledRetrievalAt, forceTS)
		}
	}

	// Resolve operator-driven force-e4. Independent annotation from
	// force-revalidate — E4 is heavy and on-demand-only by design, so
	// it's controlled separately rather than tagging along with E2/E3.
	forceE4TS, forceE4 := r.resolveForceE4(&br, log)

	// E4 hasn't been verified post-annotation iff LastFullRetrieval is
	// nil OR its CompletedAt is not strictly after forceE4TS.
	var e4ForceNeeded bool
	if forceE4 {
		alreadyPostForce := br.Status.LastFullRetrieval != nil &&
			br.Status.LastFullRetrieval.CompletedAt.After(forceE4TS)
		e4ForceNeeded = !alreadyPostForce
	}

	// E1 probe (in-process). Reads from the store end some time before the
	// reconcile does, so that their outcome can still be written to status,
	// also when it is "could not be read".
	storeCtx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	probe := probeRepository(storeCtx, br.Spec, creds)
	if !probe.storeAnswered() {
		br.Status.LastUnreachableAt = new(metav1.Now())
	}

	// Full listing: made when the inventory is due or when E3 needs a sample,
	// and at most once per reconcile.
	known := br.Status.ObservedInventory
	due := r.inventoryDue(&br, known, time.Now())
	list := sync.OnceValues(func() (*fullListing, error) {
		l, err := r.listRepository(storeCtx, &br, creds, known, due, &probe, forceTS)
		waiting = waiting || errors.Is(err, errListingQueued)
		// A listing made for E3 must not announce an empty repository ahead
		// of the inventory's own schedule: "no objects" decides whether
		// something is initialised instead of restored.
		if err == nil && (due || l.inventory.ObjectCount > 0) {
			probe.Inventory = l.inventory
		}
		return l, err
	})
	if due && probe.Reachable {
		_, _ = list() // listRepository logs what went wrong
	}
	if r.probeWalg(storeCtx, &br, creds, &probe, forceTS, time.Now()) {
		waiting = true
	}

	// Validation Jobs (E2 to E4).
	e2, e3, e4 := r.runValidations(ctx, &br, creds, probe, list, forceTS, e2ForceNeeded, e3ForceNeeded, e4ForceNeeded)

	// Honor the force annotation in status once every forced level
	// has produced a verified-after-force result. This is a strict
	// post-completion check: E2 must have a verifiedLastValidationAt
	// strictly after forceTS, and E3 (when enabled) likewise. The
	// honored timestamp lives in status.lastForceRevalidatedAt so
	// the same annotation value won't re-trigger on later cycles.
	var honoredForceAt *metav1.Time
	if force && !e2ForceNeeded && !e3ForceNeeded {
		t := metav1.NewTime(forceTS)
		honoredForceAt = &t
	}

	// Same idempotency for force-e4: honor once the post-force E4
	// has actually completed (signaled by !e4ForceNeeded after this
	// reconcile's processE4 ingested the Job result).
	var honoredForceE4At *metav1.Time
	if forceE4 && !e4ForceNeeded {
		t := metav1.NewTime(forceE4TS)
		honoredForceE4At = &t
	}

	if err := r.applyStatus(ctx, before, &br, probe, e2, e3, e4, honoredForceAt, honoredForceE4At); err != nil {
		log.Error(err, "failed to update status")
		return ctrl.Result{}, err
	}

	// The status holds the started run now, so the request is no longer needed.
	// Removing it earlier would lose both if the status could not be written. If
	// this fails, the annotation stays and is honored by the result of the run.
	if e4.startedByForce {
		if err := r.clearForceE4Annotation(ctx, &br); err != nil {
			log.Error(err, "clear force-e4 annotation")
		}
	}

	publishWaits(&br, map[string]*validationWait{
		labelLevelE2: e2.wait, labelLevelE3: e3.wait, labelLevelE4: e4.wait,
	})

	return ctrl.Result{RequeueAfter: requeueAfter(&br, e2.levelOutcome, e3, e4.levelOutcome)}, nil
}

// requeueAfter returns when to look at the repository again: after the probe
// interval, or earlier when a level waits for its validator to start or
// becomes due.
func requeueAfter(br *aretev1alpha1.BackupRepository, levels ...levelOutcome) time.Duration {
	next := br.Spec.ProbeInterval.Duration
	for _, l := range validationLevels(br) {
		if at, ok := l.dueAt(); ok && time.Until(at) > 0 {
			next = min(next, time.Until(at)+time.Second)
		}
	}
	for _, out := range levels {
		if out.recheckAfter > 0 {
			next = min(next, out.recheckAfter)
		}
	}
	return next
}

// announceLocationChange writes a status whose results were just dropped by
// discardObsoleteResults.
func (r *BackupRepositoryReconciler) announceLocationChange(
	ctx context.Context, before, br *aretev1alpha1.BackupRepository, note string,
) error {
	logf.FromContext(ctx).Info("location changed; dropping the results of the old location", "change", note)
	if err := r.writeStatus(ctx, before, br, nil); err != nil {
		return err
	}
	r.event(br, corev1.EventTypeNormal, eventLocationChanged, eventActionDropOldResult,
		note+"; the results of the old location were dropped")
	return nil
}

// writeStatus patches the status with everything that changed since before,
// and then publishes it as metrics and events, so that all three always say
// the same.
func (r *BackupRepositoryReconciler) writeStatus(
	ctx context.Context, before, br *aretev1alpha1.BackupRepository, rejected []validationLevel,
) error {
	br.Status.ObservedGeneration = br.Generation
	br.Status.ObservedLocation = repositoryLocation(br.Spec)
	if err := r.Status().Patch(ctx, br, client.MergeFrom(before)); err != nil {
		return err
	}
	if old := before.Status.ObservedLocation; old != "" && old != br.Status.ObservedLocation {
		// The series carry the format, which is part of the location. Without
		// this, those of the old format would stay at their last value.
		aretemetrics.DeleteRepository(br.Name)
	}
	publishMetrics(br)
	r.recordChanges(br, before.Status.Conditions, rejected)
	return nil
}

// runValidations reads the results of the validation Jobs of br and starts the
// next Job that is due. Two rules:
//
//   - Finished Jobs are always read, at every level, in every reconcile.
//     Jobs delete themselves ten minutes after finishing, so a result
//     that is not read promptly is lost.
//   - At most one validation Job runs per repository at a time, at any
//     level (and a limited number in the cluster, see validationQueue).
//     They contend for the repository lock (restic check takes it
//     exclusively), so overlapping runs fail each other and would report
//     a healthy repository as invalid. A level that is due while another
//     runs starts on a later reconcile: the one that has been due longest
//     first (levelOrder), and forced runs in the order E2, E3, E4.
//
// p is the probe made in this reconcile. While it cannot reach the store no
// Job is started, because its validator would fail for the same reason.
//
// list provides the full listing E3 of a wal-g repository draws its sample
// from. force2 to force4 say which levels the force annotations ask for,
// forceTS is the time in arete.io/force-revalidate.
func (r *BackupRepositoryReconciler) runValidations(
	ctx context.Context, br *aretev1alpha1.BackupRepository, creds S3Credentials, p probeResult, list listFunc,
	forceTS time.Time, force2, force3, force4 bool,
) (e2 e2Outcome, e3 levelOutcome, e4 e4Outcome) {
	log := logf.FromContext(ctx)
	jobs, err := r.listValidationJobs(ctx, r.Client, br, "")
	if err != nil {
		log.Error(err, "list validation jobs")
	} else {
		br.Status.ReadFutureJobs = slices.DeleteFunc(br.Status.ReadFutureJobs, func(uid types.UID) bool {
			return !slices.ContainsFunc(jobs, func(j batchv1.Job) bool { return j.UID == uid })
		})
	}
	// Unknown is treated as busy: better a late run than two at once.
	busy := err != nil || firstActiveJob(jobs) != nil
	free := !busy && p.Reachable
	order := []string{labelLevelE2, labelLevelE3, labelLevelE4}
	if !force2 && !force3 && !force4 {
		order = levelOrder(br, jobsAtCurrentLocation(br, jobs), time.Now())
	}
	for _, level := range order {
		var out *levelOutcome
		switch level {
		case labelLevelE2:
			e2 = r.processE2(ctx, br, forceTS, force2, free)
			out = &e2.levelOutcome
		case labelLevelE3:
			e3 = r.processE3(ctx, br, list, forceTS, force3, free)
			out = &e3
		case labelLevelE4:
			e4 = r.processE4(ctx, br, force4, free)
			out = &e4.levelOutcome
		}
		free = free && !out.jobActive && !out.wait.queued()
	}
	if !e2.wait.queued() && !e3.wait.queued() && !e4.wait.queued() {
		r.queue.leave(br.Name)
	}
	outcomes := []*levelOutcome{&e2.levelOutcome, &e3, &e4.levelOutcome}
	for i, l := range validationLevels(br) {
		r.explainRejection(ctx, br, creds, l, outcomes[i])
		if wait := outcomes[i].wait; wait != nil && !p.Reachable {
			wait.reason, wait.detail = waitStoreUnreachable, "the probe could not reach the store"
		}
		if job := outcomes[i].finishedJob; job != nil && forceTimestampInFuture(jobCompletionTime(job), time.Now()) {
			br.Status.ReadFutureJobs = append(br.Status.ReadFutureJobs, job.UID)
		}
	}

	if !busy && !e4.jobActive {
		if err := r.removeLegacyE4Claim(ctx, br); err != nil {
			log.Error(err, "Could not remove the full retrieval volume of an earlier version")
		}
	}
	return e2, e3, e4
}

// levelVerifiedAfter reports whether the given verifiedLast* timestamp
// is set AND strictly after the reference time. Used by the
// force-revalidate flow to determine whether a level still needs
// to fire under the current annotation, or whether its post-annotation
// run has already completed.
func levelVerifiedAfter(verified *metav1.Time, ref time.Time) bool {
	return verified != nil && verified.After(ref)
}

// resolveForceRevalidate parses the `arete.io/force-revalidate`
// annotation. Returns (parsed timestamp, true) if the annotation is
// fresher than status.lastForceRevalidatedAt; otherwise (zero, false).
// Malformed timestamps are logged as a warning and ignored — the
// contract is "honor or skip", never "block".
func (r *BackupRepositoryReconciler) resolveForceRevalidate(
	br *aretev1alpha1.BackupRepository,
	log logr.Logger,
) (time.Time, bool) {
	ann := br.GetAnnotations()[aretev1alpha1.AnnotationForceRevalidate]
	if ann == "" {
		return time.Time{}, false
	}
	ts, ok := parseForceTimestamp(ann)
	if !ok {
		log.Info("ignoring malformed force-revalidate annotation",
			"annotation", aretev1alpha1.AnnotationForceRevalidate,
			"value", ann,
			"acceptedFormats", "RFC3339, RFC3339Nano, or Unix epoch seconds")
		return time.Time{}, false
	}
	if forceTimestampInFuture(ts, time.Now()) {
		log.Info("ignoring force-revalidate annotation with a timestamp in the future",
			"annotation", aretev1alpha1.AnnotationForceRevalidate, "value", ann)
		return time.Time{}, false
	}
	if br.Status.LastForceRevalidatedAt != nil &&
		!ts.After(br.Status.LastForceRevalidatedAt.Time) {
		return time.Time{}, false
	}
	return ts, true
}

// forceTimestampMaxSkew is how far ahead of the controller's clock a force
// annotation's timestamp may be.
const forceTimestampMaxSkew = 5 * time.Minute

// forceTimestampInFuture reports whether ts lies further in the future than
// clock skew explains. A run only counts as "after the annotation" once it
// finishes later than ts, so a far-future value (a typo in the year, a
// laptop clock that is ahead) would restart validation back to back until
// the wall clock caught up.
func forceTimestampInFuture(ts, now time.Time) bool {
	return ts.After(now.Add(forceTimestampMaxSkew))
}

// parseForceTimestamp accepts any of the formats an operator is likely
// to feed via `kubectl annotate`:
//
//   - RFC3339, e.g.  $(date -u +%FT%TZ)            → 2026-06-26T14:55:23Z
//   - RFC3339Nano                                  → 2026-06-26T14:55:23.123456Z
//   - Unix epoch seconds, e.g. $(date +%s)         → 1782484523
//
// The Unix-epoch path is what `$(date +%s)` and most shell wrappers
// produce by default; accepting it removes a forensics-hostile silent
// failure mode where the annotation is set but arete ignores it.
//
// Returns (ts, true) on success; (zero, false) if none of the formats
// match. Caller is responsible for logging the failure.
func parseForceTimestamp(s string) (time.Time, bool) {
	if ts, err := time.Parse(time.RFC3339, s); err == nil {
		return ts, true
	}
	if ts, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return ts, true
	}
	// Unix epoch seconds. ParseInt rejects non-numeric strings so this
	// won't false-positive on "not-a-timestamp"; a 10-digit value is
	// roughly 2001-09-09 through 2286, which covers anything an
	// operator would type today.
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		// Sanity-bound the value so a typo like "1" or "999999999999999999"
		// doesn't get accepted as a 1970 or year-50000 timestamp.
		if i >= 1_000_000_000 && i < 100_000_000_000 {
			return time.Unix(i, 0).UTC(), true
		}
	}
	return time.Time{}, false
}

// clearForceE4Annotation removes the arete.io/force-e4 annotation
// from the BR after the corresponding Job has been spawned. Best
// effort: failure is logged at the call site but doesn't abort the
// reconcile.
func (r *BackupRepositoryReconciler) clearForceE4Annotation(
	ctx context.Context, br *aretev1alpha1.BackupRepository,
) error {
	if _, ok := br.GetAnnotations()[aretev1alpha1.AnnotationForceE4]; !ok {
		return nil
	}
	// JSON merge patch: setting the annotation key to null deletes it.
	// Patch a copy: the client writes the server's answer into the object,
	// which would undo status changes made in this reconcile.
	patch := []byte(`{"metadata":{"annotations":{"` + aretev1alpha1.AnnotationForceE4 + `":null}}}`)
	return r.Patch(ctx, br.DeepCopy(), client.RawPatch(types.MergePatchType, patch))
}

// resolveForceE4 parses the `arete.io/force-e4` annotation. Returns
// (parsed timestamp, true) if the annotation is fresher than
// status.lastForcedE4At; otherwise (zero, false). Mirror of
// resolveForceRevalidate — same idempotency contract: honor once
// per unique annotation value, never re-loop.
func (r *BackupRepositoryReconciler) resolveForceE4(
	br *aretev1alpha1.BackupRepository,
	log logr.Logger,
) (time.Time, bool) {
	ann := br.GetAnnotations()[aretev1alpha1.AnnotationForceE4]
	if ann == "" {
		return time.Time{}, false
	}
	ts, ok := parseForceTimestamp(ann)
	if !ok {
		log.Info("ignoring malformed force-e4 annotation",
			"annotation", aretev1alpha1.AnnotationForceE4,
			"value", ann,
			"acceptedFormats", "RFC3339, RFC3339Nano, or Unix epoch seconds")
		return time.Time{}, false
	}
	if forceTimestampInFuture(ts, time.Now()) {
		log.Info("ignoring force-e4 annotation with a timestamp in the future",
			"annotation", aretev1alpha1.AnnotationForceE4, "value", ann)
		return time.Time{}, false
	}
	if br.Status.LastForcedE4At != nil &&
		!ts.After(br.Status.LastForcedE4At.Time) {
		return time.Time{}, false
	}
	return ts, true
}

// publishMetrics snapshots the BackupRepository's status into the
// per-BR Prometheus gauges. Called every reconcile so freshness alerts
// (BackupAgeSeconds, ConditionState) reflect current state. Counters
// and histograms are bumped separately on ingest (recordValidationRun).
func publishMetrics(br *aretev1alpha1.BackupRepository) {
	format := string(br.Spec.Format)

	if br.Status.ClaimedLastSuccessfulBackup != nil {
		age := time.Since(br.Status.ClaimedLastSuccessfulBackup.Time).Seconds()
		aretemetrics.BackupAgeSeconds.WithLabelValues(br.Name, format).Set(age)
	} else {
		// No backup known: remove the series instead of leaving the last
		// age frozen, which would look like a backup that stopped ageing.
		aretemetrics.BackupAgeSeconds.DeleteLabelValues(br.Name, format)
	}

	if wal := br.Status.ObservedNewestWALSegment; wal != nil {
		aretemetrics.NewestWALSegmentAgeSeconds.WithLabelValues(br.Name, format).
			Set(time.Since(wal.ArchivedAt.Time).Seconds())
	} else {
		aretemetrics.NewestWALSegmentAgeSeconds.DeleteLabelValues(br.Name, format)
	}

	if e4 := br.Status.LastFullRetrieval; e4 != nil {
		aretemetrics.E4ThroughputBPS.WithLabelValues(br.Name, format).Set(float64(e4.ThroughputBytesPerSec))
		aretemetrics.E4BytesTransferred.WithLabelValues(br.Name, format).Set(float64(e4.BytesTransferred))
	}

	var listedAt float64 // 0: never, or not known
	if inv := br.Status.ObservedInventory; inv != nil {
		aretemetrics.InventoryObjects.WithLabelValues(br.Name, format).Set(float64(inv.ObjectCount))
		if v, ok := inv.TotalBytes.AsInt64(); ok {
			aretemetrics.InventoryBytes.WithLabelValues(br.Name, format).Set(float64(v))
		}
		if inv.ObservedAt != nil {
			listedAt = float64(inv.ObservedAt.Unix())
		}
	} else {
		// The numbers of a previous location must not stay as series.
		aretemetrics.InventoryObjects.DeleteLabelValues(br.Name, format)
		aretemetrics.InventoryBytes.DeleteLabelValues(br.Name, format)
	}
	aretemetrics.InventoryTimestamp.WithLabelValues(br.Name, format).Set(listedAt)

	for _, c := range br.Status.Conditions {
		var v float64
		switch c.Status {
		case metav1.ConditionTrue:
			v = 1
		case metav1.ConditionFalse:
			v = 0
		case metav1.ConditionUnknown:
			v = -1
		}
		aretemetrics.ConditionState.WithLabelValues(br.Name, format, c.Type).Set(v)
	}

	// A point in time, not an age: Prometheus can tell that it has passed even
	// when arete no longer reconciles this repository.
	for _, l := range validationLevels(br) {
		if until, ok := l.validUntil(br.Spec.ProbeInterval.Duration); ok {
			aretemetrics.ValidationValidUntil.WithLabelValues(br.Name, format, l.name).Set(float64(until.Unix()))
		} else {
			aretemetrics.ValidationValidUntil.DeleteLabelValues(br.Name, format, l.name)
		}
	}
	// Conditions that were removed from status (a level was disabled, the
	// size budget was unset) must not keep their last value as a series.
	for _, t := range allConditionTypes {
		if apimeta.FindStatusCondition(br.Status.Conditions, t) == nil {
			aretemetrics.ConditionState.DeleteLabelValues(br.Name, format, t)
		}
	}
}

// allConditionTypes lists every condition type arete can set on a
// BackupRepository. Keep in step with the Condition* constants.
var allConditionTypes = []string{
	aretev1alpha1.ConditionReachable,
	aretev1alpha1.ConditionBackupCurrent,
	aretev1alpha1.ConditionBucketSecurityValid,
	aretev1alpha1.ConditionSizeWithinBudget,
	aretev1alpha1.ConditionProbeHealthy,
	aretev1alpha1.ConditionMetadataValid,
	aretev1alpha1.ConditionBackupComplete,
	aretev1alpha1.ConditionSampledIntegrityValid,
	aretev1alpha1.ConditionFullRetrievalCompleted,
	aretev1alpha1.ConditionValidationHealthy,
	aretev1alpha1.ConditionHealthy,
}

// Values of the result label of arete_validation_runs_total.
const (
	runSucceeded  = "success"
	runRejected   = "failure"
	runIncomplete = "incomplete" // never started, or stopped before it gave an answer
)

// recordValidationRun bumps the run counter + duration histogram for the run
// that finished, if one did. Call it once its result has been written to the
// status: if that fails, the same Job is read again.
func recordValidationRun(br *aretev1alpha1.BackupRepository, level string, out levelOutcome) {
	if out.completedResult == nil {
		return
	}
	result := runIncomplete
	switch out.completedResult.Status {
	case metav1.ConditionTrue:
		result = runSucceeded
	case metav1.ConditionFalse:
		result = runRejected
	}
	format := string(br.Spec.Format)
	aretemetrics.ValidationRunsTotal.WithLabelValues(br.Name, format, level, result).Inc()

	if job := out.finishedJob; job != nil && job.Status.StartTime != nil {
		duration := jobCompletionTime(job).Sub(job.Status.StartTime.Time).Seconds()
		if duration > 0 {
			aretemetrics.ValidationDurationSeconds.WithLabelValues(br.Name, format, level).Observe(duration)
		}
	}
}

// e2Outcome captures what we learned about E2 this reconcile cycle.
type e2Outcome struct {
	levelOutcome
	latestBackup *aretev1alpha1.LatestBackupStatus // nil if validator didn't emit JSON or parse failed
}

// e4Outcome is the same for the full retrieval level. The time of the run
// lives in status.lastFullRetrieval.completedAt: that struct also records
// what was measured.
type e4Outcome struct {
	levelOutcome
	stats *aretev1alpha1.FullRetrievalStatus
	// unread is when the Job was created whose result has not been read, nil
	// if there is none (status.fullRetrievalStartedAt).
	unread *metav1.Time
	// startedByForce: a Job was created for the arete.io/force-e4 annotation.
	startedByForce bool
}

// readJobs learns from a level's Jobs what happened since the last
// reconcile: whether a run is in progress (and if its validator does not
// start, why), and the result of a Job that ended. Every Job that ended is an
// attempt, also if its validator never started: the next one comes after a
// pause, and other repositories go first. ingest reads the output of a Job
// whose validator gave an answer.
func (r *BackupRepositoryReconciler) readJobs(
	ctx context.Context, br *aretev1alpha1.BackupRepository, l validationLevel, jobs []batchv1.Job,
	out *levelOutcome, ingest func(job *batchv1.Job) *metav1.Condition,
) {
	if active := firstActiveJob(jobs); active != nil {
		out.jobActive = true
		r.inspectActiveJob(ctx, br, l, active, time.Now(), out)
	}

	latest := pickLatestCompletedJob(jobs)
	if latest == nil {
		return
	}
	completedAt := jobEndedAt(latest, time.Now())
	if l.lastRun != nil && !completedAt.After(l.lastRun.Time) {
		return // already read
	}

	if !jobSucceeded(latest) {
		pods, err := r.validatorPods(ctx, latest)
		if err != nil {
			// The Job is kept for ten minutes after it finished; ask again soon.
			logf.FromContext(ctx).Error(err, "read failed validation job")
			out.recheckAfter = time.Minute
			return
		}
		if why := explainFailedJob(br.Spec.Format, latest, newestOf(pods),
			apimeta.FindStatusCondition(br.Status.Conditions, l.condition)); why != nil {
			out.completedResult = r.noAnswerCondition(ctx, br, l, *why)
		}
	}
	if out.completedResult == nil {
		out.completedResult = ingest(latest)
	}
	out.completedAt, out.finishedJob = &completedAt, latest
}

// processE2 inspects existing E2 Jobs for this BR, ingests results from
// any newly-completed Job, and spawns a fresh Job when due and allowed.
// force bypasses the metadataValidationInterval cooldown for the
// `arete.io/force-revalidate` annotation whose timestamp is forceTS.
// allowSpawn is false while another validation Job runs for this BR.
func (r *BackupRepositoryReconciler) processE2(
	ctx context.Context, br *aretev1alpha1.BackupRepository,
	forceTS time.Time, force, allowSpawn bool,
) e2Outcome {
	log := logf.FromContext(ctx)
	out := e2Outcome{}
	l := e2Level(br)

	jobs, err := r.listE2Jobs(ctx, br)
	if err != nil {
		log.Error(err, "list e2 jobs")
		return out
	}

	jobs = jobsAtCurrentLocation(br, jobs)
	r.readJobs(ctx, br, l, jobs, &out.levelOutcome, func(job *batchv1.Job) *metav1.Condition {
		cond, latestBackup := r.ingestE2Result(ctx, br, job)
		out.latestBackup = latestBackup
		return cond
	})

	// Spawn a new Job if due and none currently running. Both checks count the
	// run that was read just above.
	l = l.afterJobs(jobs)
	force = force && !levelVerifiedAfter(l.lastRun, forceTS)
	now := time.Now()
	wanted := force || l.due(now)
	out.idle = !wanted && !out.jobActive
	if wanted && !out.jobActive {
		since := waitingSince(br, l, forceTS, now)
		r.startValidation(ctx, br, l, since, allowSpawn, &out.levelOutcome, func() error {
			_, err := r.spawnE2Job(ctx, br)
			return err
		})
	}

	return out
}

// processE3 mirrors processE2 for sampled retrieval. Skipped entirely
// when the level is not enabled (sampledRetrievalInterval nil), and
// SampledIntegrityValid is then removed.
func (r *BackupRepositoryReconciler) processE3(
	ctx context.Context, br *aretev1alpha1.BackupRepository, list listFunc,
	forceTS time.Time, force, allowSpawn bool,
) levelOutcome {
	log := logf.FromContext(ctx)
	out := levelOutcome{}
	l := e3Level(br)
	if br.Spec.SampledRetrievalInterval == nil {
		return out
	}

	jobs, err := r.listE3Jobs(ctx, br)
	if err != nil {
		log.Error(err, "list e3 jobs")
		return out
	}

	jobs = jobsAtCurrentLocation(br, jobs)
	r.readJobs(ctx, br, l, jobs, &out, func(job *batchv1.Job) *metav1.Condition {
		return r.ingestE3Result(ctx, br, job)
	})

	l = l.afterJobs(jobs)
	force = force && !levelVerifiedAfter(l.lastRun, forceTS)
	now := time.Now()
	wanted := force || l.due(now)
	out.idle = !wanted && !out.jobActive
	if wanted && !out.jobActive {
		since := waitingSince(br, l, forceTS, now)
		r.startValidation(ctx, br, l, since, allowSpawn, &out, func() error {
			_, err := r.spawnE3Job(ctx, br, list)
			return err
		})
	}

	return out
}

// ingestE3Result turns a finished E3 Job into a SampledIntegrityValid
// condition. Exit 0 → True; otherwise False with the last log line.
func (r *BackupRepositoryReconciler) ingestE3Result(
	ctx context.Context, br *aretev1alpha1.BackupRepository, job *batchv1.Job,
) *metav1.Condition {
	logs := r.readJobOutput(ctx, job)
	if !jobSucceeded(job) {
		return condFalse(
			aretev1alpha1.ReasonSampledIntegrityFailed,
			fmt.Sprintf("sampled retrieval failed; last log: %s", r.lastLogLine(ctx, br, logs)),
		)
	}
	return condTrue(
		aretev1alpha1.ReasonProbeSucceeded,
		fmt.Sprintf("sampled retrieval ok; last log: %s", r.lastLogLine(ctx, br, logs)),
	)
}

// processE4 mirrors processE3 for full retrieval. Without
// fullRetrievalInterval it starts a Job only for the force annotation. Uses
// LastFullRetrieval.CompletedAt as both the "we already ingested this Job"
// marker and the "due for another run" anchor, there is no separate
// VerifiedLastFullRetrievalAt field.
func (r *BackupRepositoryReconciler) processE4(
	ctx context.Context, br *aretev1alpha1.BackupRepository, forceNeeded, allowSpawn bool,
) e4Outcome {
	log := logf.FromContext(ctx)
	started := br.Status.FullRetrievalStartedAt
	out := e4Outcome{unread: started}
	l := e4Level(br)

	jobs, err := r.listE4Jobs(ctx, br)
	if err != nil {
		log.Error(err, "list e4 jobs")
		return out
	}

	// A version of arete that does not know the field can have read the result.
	if len(jobs) == 0 && started != nil && !levelVerifiedAfter(l.lastRun, started.Time) {
		out = lostFullRetrieval(br, l, *started)
		l.lastRun = started
	}

	// Ingest any completed Job result unconditionally — even if neither
	// schedule nor force is active right now, a Job that completed under
	// a previous force annotation (now cleared) still needs its result
	// recorded. Without this, a completed E4 from a force trigger whose
	// annotation was removed between spawn and ingest would never make
	// it into status.lastFullRetrieval.
	r.readJobs(ctx, br, l, jobs, &out.levelOutcome, func(job *batchv1.Job) *metav1.Condition {
		cond, stats := r.ingestE4Result(ctx, br, job)
		out.stats = stats
		return cond
	})
	if out.finishedJob != nil {
		if out.stats == nil {
			// The Job ended without a STATS line: killed at its deadline,
			// evicted, never started, or it crashed. Record that it ended.
			// Without this the same Job would be read again on every
			// reconcile, a scheduled E4 would restart at once, and a
			// failed on-demand E4 would vanish from status.
			out.stats = &aretev1alpha1.FullRetrievalStatus{TriggerSource: e4TriggerSource(out.finishedJob)}
		}
		out.stats.CompletedAt = metav1.NewTime(*out.completedAt)
	}
	if len(jobs) == 0 || out.finishedJob != nil {
		out.unread = nil
	}
	if active := firstActiveJob(jobs); active != nil {
		out.unread = &active.CreationTimestamp
	}

	// Spawn a new Job if E4 is due by its interval, or if the force annotation
	// asks for a run that has not been read just above.
	now := time.Now()
	l = l.afterJobs(jobs)
	forcedAt, _ := r.resolveForceE4(br, logr.Discard()) // the caller has logged a malformed value
	forceNeeded = forceNeeded && !levelVerifiedAfter(l.lastRun, forcedAt)
	wanted := l.due(now) || forceNeeded
	out.idle = !wanted && !out.jobActive
	if wanted && !out.jobActive {
		since := waitingSince(br, l, forcedAt, now)
		r.startValidation(ctx, br, l, since, allowSpawn, &out.levelOutcome, func() error {
			job, err := r.spawnE4Job(ctx, br, forceNeeded)
			if err == nil {
				// The label on the Job says that this run was forced. Reconcile
				// removes the annotation once the started run is in the status.
				out.unread, out.startedByForce = &job.CreationTimestamp, forceNeeded
			}
			return err
		})
	}

	return out
}

// e4TriggerSource reads from the Job's label whether the run was started
// on demand or by the schedule.
func e4TriggerSource(job *batchv1.Job) aretev1alpha1.TriggerSource {
	if job.Labels[labelTriggerSource] == string(aretev1alpha1.TriggerSourceManual) {
		return aretev1alpha1.TriggerSourceManual
	}
	return aretev1alpha1.TriggerSourceScheduled
}

// ingestE4Result turns a finished E4 Job into a (FullRetrievalCompleted
// condition, FullRetrievalStatus) pair. The condition reflects exit
// code; the stats come from the validator's STATS line. On failure we
// still try to parse stats — partial timing tells the user how far the
// retrieval got before bailing.
func (r *BackupRepositoryReconciler) ingestE4Result(
	ctx context.Context, br *aretev1alpha1.BackupRepository, job *batchv1.Job,
) (*metav1.Condition, *aretev1alpha1.FullRetrievalStatus) {
	logs := r.readJobOutput(ctx, job)
	stats := parseE4Stats(logs)
	// Restore the trigger source from the Job's label — parseE4Stats
	// can't know what triggered the spawn; spawnE4Job set the label
	// based on the forceNeeded flag at spawn time.
	if stats != nil {
		stats.TriggerSource = e4TriggerSource(job)
	}
	if !jobSucceeded(job) {
		logs, _, _ = strings.Cut(logs, "\nSTATS ") // the last line does not say why it failed
		return condFalse(
			aretev1alpha1.ReasonFullRetrievalFailed,
			fmt.Sprintf("full retrieval failed; last log: %s", r.lastLogLine(ctx, br, logs)),
		), stats
	}
	return condTrue(
		aretev1alpha1.ReasonProbeSucceeded,
		fmt.Sprintf("full retrieval ok; last log: %s", r.lastLogLine(ctx, br, logs)),
	), stats
}

// ingestE2Result turns a finished Job into a (MetadataValid condition,
// claimedLatestBackup struct). The condition reflects exit code; the
// LatestBackup is parsed from the validator's JSON output if present.
// On failure, both reflect the diagnostic last log line.
func (r *BackupRepositoryReconciler) ingestE2Result(
	ctx context.Context, br *aretev1alpha1.BackupRepository, job *batchv1.Job,
) (*metav1.Condition, *aretev1alpha1.LatestBackupStatus) {
	logs := r.readJobOutput(ctx, job)
	if !jobSucceeded(job) {
		return condFalse(
			aretev1alpha1.ReasonMetadataValidationFailed,
			fmt.Sprintf("validator failed; last log: %s", r.lastLogLine(ctx, br, logs)),
		), nil
	}
	latestBackup := parseE2Output(br.Spec.Format, logs)
	return condTrue(
		aretev1alpha1.ReasonProbeSucceeded,
		fmt.Sprintf("validator exit 0; last log: %s", r.lastLogLine(ctx, br, logs)),
	), latestBackup
}

// lastLine extracts the last non-empty line from multi-line output.
// Used to keep the condition message short while still informative.
func lastLine(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	for _, line := range slices.Backward(lines) {
		l := strings.TrimSpace(line)
		if l != "" {
			return shorten(l, 200)
		}
	}
	return "(no output)"
}

// resolveCredentials reads the cross-namespace Secret referenced by
// spec.s3.credentialsSecret. Returns a clear error if the Secret is missing
// or required keys are absent — the strict contract demands a loud failure,
// not a silent fallback.
func resolveCredentials(
	ctx context.Context, c client.Reader, br *aretev1alpha1.BackupRepository,
) (S3Credentials, error) {
	var secret corev1.Secret
	key := types.NamespacedName{
		Namespace: br.Spec.S3.CredentialsSecret.Namespace,
		Name:      br.Spec.S3.CredentialsSecret.Name,
	}
	if err := c.Get(ctx, key, &secret); err != nil {
		if apierrors.IsNotFound(err) {
			return S3Credentials{}, fmt.Errorf("%w: %s", ErrCredentialsSecretNotFound, key)
		}
		return S3Credentials{}, fmt.Errorf("%w: %s: %w", errCredentialsSecretUnreadable, key, err)
	}

	mapping := br.Spec.S3.CredentialsSecret.KeyMapping
	access := string(secret.Data[secretKeyFor("AWS_ACCESS_KEY_ID", mapping)])
	secretKey := string(secret.Data[secretKeyFor("AWS_SECRET_ACCESS_KEY", mapping)])
	if access == "" || secretKey == "" {
		return S3Credentials{}, fmt.Errorf(
			"secret %s missing data for AWS_ACCESS_KEY_ID and/or AWS_SECRET_ACCESS_KEY (after keyMapping)",
			key,
		)
	}
	return S3Credentials{
		AccessKeyID:     access,
		SecretAccessKey: secretKey,
		SessionToken:    string(secret.Data[secretKeyFor("AWS_SESSION_TOKEN", mapping)]),
	}, nil
}

// secretKeyFor resolves a canonical env-var name to the actual key in
// the user's Secret. Returns the canonical name itself if no override
// is provided (identity mapping).
func secretKeyFor(canonical string, mapping map[string]string) string {
	if remapped, ok := mapping[canonical]; ok && remapped != "" {
		return remapped
	}
	return canonical
}

// recordCredentialsFailure handles the pre-probe failure case (no creds,
// so we can't reach S3 at all). Sets Reachable=False with a clear reason
// but preserves prior E2/E3/E4 conditions: a credential gap is an
// observability problem, not evidence that the data on the other side
// has rotted. They still expire like any other result (see settleLevel).
// When credentials return and validation runs, those preserved conditions
// get refreshed through the normal path.
func (r *BackupRepositoryReconciler) recordCredentialsFailure(
	ctx context.Context, before, br *aretev1alpha1.BackupRepository, credErr error,
) (ctrl.Result, error) {
	now := metav1.Now()
	br.Status.LastProbedAt = &now
	waits := waitsForCredentials(br, now.Time, credErr)

	r.applyConditions(br, conditionInputs{
		reachable:              condFalse(aretev1alpha1.ReasonCredentialsUnavailable, credErr.Error()),
		metadataValid:          settleLevel(br, e2Level(br), levelOutcome{wait: waits[labelLevelE2]}, now.Time),
		backupComplete:         preservedCondition(br, aretev1alpha1.ConditionBackupComplete),
		sampledIntegrityValid:  settleLevel(br, e3Level(br), levelOutcome{wait: waits[labelLevelE3]}, now.Time),
		fullRetrievalCompleted: settleLevel(br, e4Level(br), levelOutcome{wait: waits[labelLevelE4]}, now.Time),
	})

	if err := r.writeStatus(ctx, before, br, nil); err != nil {
		return ctrl.Result{}, err
	}
	publishWaits(br, waits)
	return ctrl.Result{RequeueAfter: br.Spec.ProbeInterval.Duration}, nil
}

// preservedCondition returns a copy of the named condition if it
// represents real (i.e., not LayerTwoNotYetAvailable) state, else nil.
// Used to keep E2/E3/E4 visible between runs and across an observability
// gap rather than blanking them to Unknown.
func preservedCondition(br *aretev1alpha1.BackupRepository, conditionType string) *metav1.Condition {
	existing := apimeta.FindStatusCondition(br.Status.Conditions, conditionType)
	if existing == nil || existing.Reason == aretev1alpha1.ReasonLayerTwoNotYetAvailable {
		return nil
	}
	c := *existing
	return &c
}

// applyStatus computes every condition and updates the structured status
// fields from the probe + e2 + e3 + e4 outcomes, then patches the
// BackupRepository. honoredForceAt / honoredForceE4At, when non-nil,
// are the parsed annotation values that this cycle just honored —
// recorded in status so the same annotation value won't loop.
func (r *BackupRepositoryReconciler) applyStatus(
	ctx context.Context, before, br *aretev1alpha1.BackupRepository,
	p probeResult, e2 e2Outcome, e3 levelOutcome, e4 e4Outcome,
	honoredForceAt *metav1.Time,
	honoredForceE4At *metav1.Time,
) error {
	now := metav1.Now()

	br.Status.LastProbedAt = &now
	if honoredForceAt != nil {
		br.Status.LastForceRevalidatedAt = honoredForceAt
	}
	if honoredForceE4At != nil {
		br.Status.LastForcedE4At = honoredForceE4At
	}
	applyProbeToStatus(&br.Status, p)

	st := &br.Status
	// E2-owned formats (restic) overwrite claimedLatestBackup from the
	// validator output. E1-owned formats (wal-g) leave E2's nil alone: the
	// E1 write above already set the field.
	if e2.latestBackup != nil {
		st.ClaimedLatestBackup = e2.latestBackup
	}
	recordRun(&st.VerifiedLastValidationAt, &st.VerifiedLastSuccessfulValidationAt, e2.levelOutcome)
	recordRun(&st.VerifiedLastSampledRetrievalAt, &st.VerifiedLastSuccessfulSampledRetrievalAt, e3)
	// LastFullRetrieval is the timing source-of-truth for E4.
	if e4.stats != nil {
		st.LastFullRetrieval = e4.stats
	}
	recordSuccess(&st.VerifiedLastSuccessfulFullRetrievalAt, e4.levelOutcome)
	st.FullRetrievalStartedAt = e4.unread
	recordKnownBackup(br, p.BackupListed)

	metadataValid := settleLevel(br, e2Level(br), e2.levelOutcome, now.Time)
	sampledIntegrityValid := settleLevel(br, e3Level(br), e3, now.Time)
	fullRetrievalCompleted := settleLevel(br, e4Level(br), e4.levelOutcome, now.Time)

	// Without a condition the recorded times of a level are not authoritative
	// (the level is disabled, or the condition is missing or was reset). Clear
	// them, so the level counts as due and starts like a new one. A success from
	// before would count as expired once the level is enabled again.
	if metadataValid == nil {
		st.VerifiedLastValidationAt, st.VerifiedLastSuccessfulValidationAt = nil, nil
	}
	if sampledIntegrityValid == nil {
		st.VerifiedLastSampledRetrievalAt, st.VerifiedLastSuccessfulSampledRetrievalAt = nil, nil
	}
	if fullRetrievalCompleted == nil {
		st.LastFullRetrieval, st.VerifiedLastSuccessfulFullRetrievalAt = nil, nil
	}

	r.applyConditions(br, conditionInputs{
		reachable: condFromBool(p.Reachable, p.ReachableReason, p.ReachableMessage),
		bucketSecurityValid: ifReachable(p.Reachable,
			condFromBool(p.BucketSecurityValid, p.BucketSecurityReason, p.BucketSecurityMessage)),
		backupCurrent:          backupCurrentCondition(br, p, now.Time),
		metadataValid:          metadataValid,
		backupComplete:         p.BackupComplete,
		e2JobActive:            e2.jobActive,
		e2Wait:                 e2.wait,
		sampledIntegrityValid:  sampledIntegrityValid,
		e3JobActive:            e3.jobActive,
		e3Wait:                 e3.wait,
		fullRetrievalCompleted: fullRetrievalCompleted,
		e4JobActive:            e4.jobActive,
		e4Wait:                 e4.wait,
	})

	var rejected []validationLevel
	outcomes := []levelOutcome{e2.levelOutcome, e3, e4.levelOutcome}
	for i, l := range validationLevels(br) {
		if c := outcomes[i].completedResult; c != nil && c.Status == metav1.ConditionFalse {
			rejected = append(rejected, l)
		}
	}
	if err := r.writeStatus(ctx, before, br, rejected); err != nil {
		return err
	}
	for i, l := range validationLevels(br) {
		recordValidationRun(br, l.name, outcomes[i])
		if outcomes[i].jobActive && outcomes[i].notRun != nil {
			r.queue.wakeNext() // the Job has given its slot back, see runningValidations
		}
	}
	return nil
}

// conditionInputs lets applyConditions decide which optional E1 sub-
// conditions to emit (SizeWithinBudget only if budget set; etc.) and which
// to leave absent.
type conditionInputs struct {
	reachable           *metav1.Condition
	bucketSecurityValid *metav1.Condition
	backupCurrent       *metav1.Condition
	// metadataValid is the settled condition of E2 (see settleLevel). nil
	// means there has been neither a result nor a failed attempt yet.
	metadataValid *metav1.Condition
	// e2JobActive is true if an E2 Job is currently running. Used to
	// pick the right Unknown reason for MetadataValid in the no-result
	// case (job is in flight vs. genuinely not yet available).
	e2JobActive bool
	// e2Wait is set while an E2 run is due and has not started. It explains
	// the Unknown in the no-result case. Same for e3Wait and e4Wait.
	e2Wait *validationWait
	// backupComplete is the last completeness check of a wal-g repository.
	// nil removes the condition: other formats have no such check.
	backupComplete *metav1.Condition
	// sampledIntegrityValid: same shape as metadataValid but for E3.
	// Combined with "is E3 enabled at all" decides whether to emit the
	// condition.
	sampledIntegrityValid *metav1.Condition
	e3JobActive           bool
	e3Wait                *validationWait
	// fullRetrievalCompleted: same shape, for E4.
	fullRetrievalCompleted *metav1.Condition
	e4JobActive            bool
	e4Wait                 *validationWait
}

// applyConditions writes the full condition set onto br.Status.Conditions:
//   - E1 sub-conditions from the inputs (Reachable, BucketSecurityValid,
//     BackupCurrent) plus optional SizeWithinBudget (Unknown until
//     inventory ships)
//   - E2-E4 sub-conditions: present if their interval is set in the spec;
//     status Unknown until the corresponding pass ships
//   - Rollups: ProbeHealthy (E1), ValidationHealthy (E2-E4), Healthy
func (r *BackupRepositoryReconciler) applyConditions(
	br *aretev1alpha1.BackupRepository, in conditionInputs,
) {
	cs := &br.Status.Conditions

	// E1 sub-conditions
	setCondition(cs, aretev1alpha1.ConditionReachable, in.reachable)
	if in.bucketSecurityValid != nil {
		setCondition(cs, aretev1alpha1.ConditionBucketSecurityValid, in.bucketSecurityValid)
	} else {
		setCondition(cs, aretev1alpha1.ConditionBucketSecurityValid,
			condUnknown(aretev1alpha1.ReasonProbeSucceeded, "not yet evaluated this cycle"))
	}
	if in.backupCurrent != nil {
		setCondition(cs, aretev1alpha1.ConditionBackupCurrent, in.backupCurrent)
	} else {
		setCondition(cs, aretev1alpha1.ConditionBackupCurrent,
			condUnknown(aretev1alpha1.ReasonProbeSucceeded, "not yet evaluated this cycle"))
	}

	// SizeWithinBudget — only if budget is set. Compares
	// observedInventory.totalBytes against spec.expectedSizeBudget.
	if br.Spec.ExpectedSizeBudget != nil {
		setCondition(cs, aretev1alpha1.ConditionSizeWithinBudget,
			computeSizeWithinBudget(br))
	} else {
		removeCondition(cs, aretev1alpha1.ConditionSizeWithinBudget)
	}

	// MetadataValid (E2): preserve the latest result if we have one;
	// otherwise emit a clear Unknown distinguishing "Job in flight" from
	// "haven't run one yet."
	switch {
	case in.metadataValid != nil:
		setCondition(cs, aretev1alpha1.ConditionMetadataValid, in.metadataValid)
	case in.e2JobActive:
		setCondition(cs, aretev1alpha1.ConditionMetadataValid, condUnknown(
			aretev1alpha1.ReasonLayerTwoNotYetAvailable,
			"E2 validation Job in flight; result will land on next reconcile"))
	default:
		setCondition(cs, aretev1alpha1.ConditionMetadataValid, condUnknown(
			aretev1alpha1.ReasonLayerTwoNotYetAvailable,
			"no E2 validation has completed yet"+in.e2Wait.note()))
	}

	if in.backupComplete != nil {
		setCondition(cs, aretev1alpha1.ConditionBackupComplete, in.backupComplete)
	} else {
		removeCondition(cs, aretev1alpha1.ConditionBackupComplete)
	}

	// SampledIntegrityValid (E3): present only if E3 enabled. Preserve
	// latest result if available; otherwise distinguish "Job in flight"
	// from "no E3 has run yet."
	if br.Spec.SampledRetrievalInterval != nil {
		switch {
		case in.sampledIntegrityValid != nil:
			setCondition(cs, aretev1alpha1.ConditionSampledIntegrityValid, in.sampledIntegrityValid)
		case in.e3JobActive:
			setCondition(cs, aretev1alpha1.ConditionSampledIntegrityValid, condUnknown(
				aretev1alpha1.ReasonLayerTwoNotYetAvailable,
				"E3 sampled retrieval Job in flight; result will land on next reconcile"))
		default:
			setCondition(cs, aretev1alpha1.ConditionSampledIntegrityValid, condUnknown(
				aretev1alpha1.ReasonLayerTwoNotYetAvailable,
				"no E3 sampled retrieval has completed yet"+in.e3Wait.note()))
		}
	} else {
		removeCondition(cs, aretev1alpha1.ConditionSampledIntegrityValid)
	}
	// FullRetrievalCompleted (E4): emit whenever E4 is meaningful for
	// this BR — i.e., scheduled (interval set), in-flight, or there's
	// a prior result or failed attempt to report. The annotation-only path
	// (no interval) must still surface a condition once E4 has run at least
	// once; otherwise the operator forces an E4, gets a
	// status.lastFullRetrieval payload, but sees no condition in
	// `kubectl get br` (silent success).
	e4Meaningful := br.Spec.FullRetrievalInterval != nil ||
		in.fullRetrievalCompleted != nil ||
		in.e4JobActive ||
		br.Status.FullRetrievalStartedAt != nil // finished, but not readable yet
	if e4Meaningful {
		switch {
		case in.fullRetrievalCompleted != nil:
			setCondition(cs, aretev1alpha1.ConditionFullRetrievalCompleted, in.fullRetrievalCompleted)
		case in.e4JobActive:
			setCondition(cs, aretev1alpha1.ConditionFullRetrievalCompleted, condUnknown(
				aretev1alpha1.ReasonLayerTwoNotYetAvailable,
				"E4 full retrieval Job in flight; result will land on next reconcile"))
		default:
			setCondition(cs, aretev1alpha1.ConditionFullRetrievalCompleted, condUnknown(
				aretev1alpha1.ReasonLayerTwoNotYetAvailable,
				"no E4 full retrieval has completed yet"+in.e4Wait.note()))
		}
	} else {
		removeCondition(cs, aretev1alpha1.ConditionFullRetrievalCompleted)
	}

	// Rollups — recompute from the now-current condition set
	probeHealthy := rollupAND(*cs,
		aretev1alpha1.ConditionReachable,
		aretev1alpha1.ConditionBucketSecurityValid,
		aretev1alpha1.ConditionBackupCurrent,
		aretev1alpha1.ConditionSizeWithinBudget, // skipped if absent
	)
	setCondition(cs, aretev1alpha1.ConditionProbeHealthy, &probeHealthy)

	validationHealthy := rollupAND(*cs,
		aretev1alpha1.ConditionMetadataValid,
		aretev1alpha1.ConditionBackupComplete,        // skipped if absent
		aretev1alpha1.ConditionSampledIntegrityValid, // skipped if absent
		aretev1alpha1.ConditionFullRetrievalCompleted,
	)
	setCondition(cs, aretev1alpha1.ConditionValidationHealthy, &validationHealthy)

	overall := rollupAND(*cs,
		aretev1alpha1.ConditionProbeHealthy,
		aretev1alpha1.ConditionValidationHealthy,
	)
	setCondition(cs, aretev1alpha1.ConditionHealthy, &overall)

	// Every condition is recomputed each cycle, so all of them describe the
	// generation being reconciled (API conventions: conditions carry
	// observedGeneration so a reader can tell a stale condition from a
	// current one after a spec change).
	for i := range *cs {
		(*cs)[i].ObservedGeneration = br.Generation
	}
}

// applyProbeToStatus copies what the E1 probe learned into status.
//
// The fields that describe the repository's backup state are overwritten
// only when the probe actually determined that state: the store was
// reachable and the format lookup completed. Otherwise the last known
// values stay, so "could not find out" never erases what was known and
// never reads as "there is no backup". When the lookup did complete, a nil
// timestamp is written through: the repository really is empty.
func applyProbeToStatus(st *aretev1alpha1.BackupRepositoryStatus, p probeResult) {
	if p.Reachable && p.BackupStateErr == nil {
		st.DetectedFormat = p.DetectedFormat
		st.DetectedVersion = p.DetectedVersion
		st.ClaimedLastSuccessfulBackup = p.LastSuccessfulBackup

		// Per-format ownership of claimedLatestBackup:
		//   - wal-g: E1 owns it (sentinels are plaintext) and writes it
		//     every cycle, including nil when no sentinel exists.
		//   - restic: E2 owns it. The probe has nothing to say, so the
		//     value from the last E2 run stays.
		if p.LatestBackup != nil || p.DetectedFormat == string(aretev1alpha1.BackupFormatWalg) {
			st.ClaimedLatestBackup = p.LatestBackup
		}
		st.ObservedNewestWALSegment = p.NewestWALSegment
	}
	if p.Inventory != nil || p.InventoryObsolete {
		st.ObservedInventory = p.Inventory
	}
}

// backupCurrentCondition derives BackupCurrent from the probe. It is
// Unknown whenever arete could not determine the backup state (store
// unreachable, lookup failed, format not implemented). True and False are
// reserved for an answer the store actually gave. Call after
// applyProbeToStatus, since the lag check reads status.
func backupCurrentCondition(
	br *aretev1alpha1.BackupRepository, p probeResult, now time.Time,
) *metav1.Condition {
	switch {
	case !p.Reachable:
		return condUnknown(aretev1alpha1.ReasonS3Unreachable, "skipped: phase-1 reachability failed")
	case errors.Is(p.BackupStateErr, errFormatNotImplemented):
		return condUnknown(aretev1alpha1.ReasonFormatNotImplemented,
			fmt.Sprintf("format %q is not implemented; arete cannot tell whether a backup exists", br.Spec.Format))
	case p.BackupStateErr != nil:
		return condUnknown(aretev1alpha1.ReasonBackupStateUnreadable,
			"could not determine the latest backup: "+p.BackupStateErr.Error())
	}
	c := computeBackupCurrent(br, now)
	if p.IgnoredBackup != "" {
		c.Message += "; " + p.IgnoredBackup
	}
	return c
}

// computeSizeWithinBudget returns SizeWithinBudget True/False/Unknown:
//   - Unknown if observedInventory hasn't been recorded yet.
//   - True  if inventory.totalBytes <= spec.expectedSizeBudget.
//   - False (SizeBudgetExceeded) when over.
func computeSizeWithinBudget(br *aretev1alpha1.BackupRepository) *metav1.Condition {
	if br.Status.ObservedInventory == nil {
		return condUnknown(
			aretev1alpha1.ReasonLayerTwoNotYetAvailable,
			"observedInventory not yet recorded; first inventory probe pending",
		)
	}
	have := br.Status.ObservedInventory.TotalBytes
	budget := *br.Spec.ExpectedSizeBudget
	if have.Cmp(budget) <= 0 {
		return condTrue(
			aretev1alpha1.ReasonProbeSucceeded,
			fmt.Sprintf("inventory %s within budget %s", have.String(), budget.String()),
		)
	}
	return condFalse(
		aretev1alpha1.ReasonSizeBudgetExceeded,
		fmt.Sprintf("inventory %s exceeds budget %s", have.String(), budget.String()),
	)
}

// computeBackupCurrent applies the lag check: True iff
// claimedLastSuccessfulBackup is within spec.maxBackupLag of now.
// False with RepositoryEmpty if no backup has been detected at all.
// Unknown if its time lies in the future, which is so only if there is no
// other backup (see byAge): it would stay "current" until then, however long
// ago it was made.
func computeBackupCurrent(br *aretev1alpha1.BackupRepository, now time.Time) *metav1.Condition {
	last := br.Status.ClaimedLastSuccessfulBackup
	if last == nil {
		return condFalse(
			aretev1alpha1.ReasonRepositoryEmpty,
			"no backup detected in repository",
		)
	}
	if forceTimestampInFuture(last.Time, now) {
		return condUnknown(aretev1alpha1.ReasonBackupTimeInFuture, fmt.Sprintf(
			"the most recent backup is dated %s, which is in the future: the clock of the store or of arete is wrong, "+
				"so the age of the backup is not known", stamp(last.Time)))
	}
	lag := now.Sub(last.Time)
	if lag <= br.Spec.MaxBackupLag.Duration {
		return condTrue(
			aretev1alpha1.ReasonProbeSucceeded,
			fmt.Sprintf("most recent backup is %s old (within %s)",
				lag.Round(time.Second), br.Spec.MaxBackupLag.Duration),
		)
	}
	return condFalse(
		aretev1alpha1.ReasonBackupLagExceeded,
		fmt.Sprintf("most recent backup is %s old (exceeds %s)",
			lag.Round(time.Second), br.Spec.MaxBackupLag.Duration),
	)
}

// ifReachable returns the given condition if reachable; otherwise an
// Unknown condition with a "not evaluated this cycle" message — used to
// gate downstream sub-conditions on phase-1 success without leaving them
// stale-True from a previous reconcile.
func ifReachable(reachable bool, c *metav1.Condition) *metav1.Condition {
	if !reachable {
		return condUnknown(aretev1alpha1.ReasonS3Unreachable, "skipped: phase-1 reachability failed")
	}
	return c
}

// ----- condition helpers -----

func condTrue(reason, message string) *metav1.Condition {
	return &metav1.Condition{Status: metav1.ConditionTrue, Reason: reason, Message: message}
}
func condFalse(reason, message string) *metav1.Condition {
	return &metav1.Condition{Status: metav1.ConditionFalse, Reason: reason, Message: message}
}
func condUnknown(reason, message string) *metav1.Condition {
	return &metav1.Condition{Status: metav1.ConditionUnknown, Reason: reason, Message: message}
}

func condFromBool(ok bool, reason, message string) *metav1.Condition {
	if ok {
		return condTrue(reason, message)
	}
	return condFalse(reason, message)
}

// setCondition writes the given condition, copying status/reason/message
// onto a properly-typed metav1.Condition with the supplied Type.
func setCondition(cs *[]metav1.Condition, condType string, c *metav1.Condition) {
	if c == nil {
		return
	}
	out := *c
	out.Type = condType
	apimeta.SetStatusCondition(cs, out)
}

func removeCondition(cs *[]metav1.Condition, condType string) {
	apimeta.RemoveStatusCondition(cs, condType)
}

// rollupAND computes the AND of the given condition types, skipping any
// that are absent from the set. Result:
//   - False if any present condition is False
//   - Unknown if any present condition is Unknown (and none is False), with
//     the reason and message of the first one
//   - True if all present conditions are True
//   - Unknown if no condition of any of the requested types is present
func rollupAND(cs []metav1.Condition, condTypes ...string) metav1.Condition {
	var anyFalse, anyUnknown, anyTrue bool
	var falseMsg, unknownMsg, unknownReason string
	for _, t := range condTypes {
		c := apimeta.FindStatusCondition(cs, t)
		if c == nil {
			continue
		}
		switch c.Status {
		case metav1.ConditionFalse:
			anyFalse = true
			if falseMsg == "" {
				falseMsg = fmt.Sprintf("%s: %s", t, c.Message)
			}
		case metav1.ConditionUnknown:
			anyUnknown = true
			if unknownMsg == "" {
				unknownMsg = fmt.Sprintf("%s: %s", t, c.Message)
				unknownReason = c.Reason
			}
		case metav1.ConditionTrue:
			anyTrue = true
		}
	}
	switch {
	case anyFalse:
		return metav1.Condition{
			Status:  metav1.ConditionFalse,
			Reason:  "RolledUp",
			Message: falseMsg,
		}
	case anyUnknown:
		return metav1.Condition{
			Status:  metav1.ConditionUnknown,
			Reason:  unknownReason,
			Message: unknownMsg,
		}
	case anyTrue:
		return metav1.Condition{
			Status:  metav1.ConditionTrue,
			Reason:  aretev1alpha1.ReasonProbeSucceeded,
			Message: "all required sub-conditions True",
		}
	default:
		return metav1.Condition{
			Status:  metav1.ConditionUnknown,
			Reason:  aretev1alpha1.ReasonLayerTwoNotYetAvailable,
			Message: "no sub-conditions present",
		}
	}
}

// ----- secret watch -----

// mapSecretToRepositories returns reconcile requests for every
// BackupRepository that references the given Secret as its credentialsSecret.
// Wired via Watches() so credential rotation triggers an immediate reprobe
// rather than waiting for the next probeInterval tick.
//
// The watch delivers metadata only, never the Secret's content.
func (r *BackupRepositoryReconciler) mapSecretToRepositories(
	ctx context.Context, secret client.Object,
) []reconcile.Request {
	var list aretev1alpha1.BackupRepositoryList
	if err := r.List(ctx, &list); err != nil {
		return nil
	}
	var requests []reconcile.Request
	for i := range list.Items {
		ref := list.Items[i].Spec.S3.CredentialsSecret
		if ref.Name == secret.GetName() && ref.Namespace == secret.GetNamespace() {
			requests = append(requests, reconcile.Request{
				NamespacedName: client.ObjectKeyFromObject(&list.Items[i]),
			})
		}
	}
	return requests
}

// SetupWithManager sets up the controller with the Manager.
//
// Reconcile triggers:
//   - For()    — spec changes (GenerationChangedPredicate) OR
//     `arete.io/force-revalidate` annotation changes (custom
//     predicate). Status-only updates are filtered to avoid the
//     self-feeding loop that LastProbedAt-on-every-cycle would
//     otherwise produce.
//   - Owns()   — Job state changes (created/scheduled/complete/deleted).
//   - Watches(): a Job that stopped running: wakes the repositories whose
//     turn it is under the cluster-wide limit (nextInQueue).
//   - Watches()— Secret create/update/delete via mapSecretToRepositories.
//   - Channel: a repository whose turn for the full listing has come, or that
//     is first in the queue when a validation slot was given back.
//   - Periodic — Result{RequeueAfter: probeInterval} from each Reconcile.
func (r *BackupRepositoryReconciler) SetupWithManager(mgr ctrl.Manager) error {
	// Room for the wake-ups of all workers. A reconcile sends one when its turn
	// for the listing ends, and up to one per level when it gives back a slot.
	r.listings.wake = make(chan event.GenericEvent, 4*maxConcurrentRepositories)
	r.queue.wake = r.listings.wake
	return ctrl.NewControllerManagedBy(mgr).
		For(&aretev1alpha1.BackupRepository{},
			builder.WithPredicates(predicate.Or(
				predicate.GenerationChangedPredicate{},
				forceRevalidatePredicate{},
			))).
		Owns(&batchv1.Job{}).
		Watches(
			&batchv1.Job{},
			handler.EnqueueRequestsFromMapFunc(r.nextInQueue),
			builder.WithPredicates(slotFreedPredicate{}),
		).
		WatchesMetadata(
			&corev1.Secret{},
			handler.EnqueueRequestsFromMapFunc(r.mapSecretToRepositories),
		).
		WatchesRawSource(source.Channel(r.listings.wake, &handler.EnqueueRequestForObject{})).
		Named("backuprepository").
		WithOptions(repositoryControllerOptions()).
		Complete(r)
}

// maxConcurrentRepositories is how many repositories are reconciled at the
// same time. A reconcile includes the S3 probe, and for one repository at a
// time (see listingQueue) a full listing that can take minutes, so a single
// worker cannot keep up with a few dozen repositories.
const maxConcurrentRepositories = 4

// storeTimeout bounds all reads from the store in one reconcile. It leaves room
// for the longest ones, a full listing and the check of the newest wal-g base
// backup, one after the other.
const storeTimeout = inventoryTimeout + walgCheckTimeout + 5*time.Minute

// reconcileTimeout ends a reconcile that hangs for whatever reason. The worker
// is free again, and so are the repository's turn for a listing and its
// validation slot. It must exceed storeTimeout: with the context of the
// reconcile gone nothing can be written to status, and the last one, possibly
// a healthy one, would stay.
const reconcileTimeout = storeTimeout + defaultReconcileTimeout

// repositoryControllerOptions returns the queue and worker settings of the
// BackupRepository controller.
//
// The queue is plain first-in-first-out. controller-runtime's default, a
// priority queue, ranks the objects listed at start-up below every later
// event and keeps that rank on each periodic requeue. Probing every
// repository on schedule is the purpose of this controller. With the priority
// queue and one worker, a few repositories with busy validation Jobs can keep
// the worker occupied after a restart while the others are never probed
// again, their status frozen at its last value.
func repositoryControllerOptions() controller.Options {
	return controller.Options{
		MaxConcurrentReconciles: maxConcurrentRepositories,
		UsePriorityQueue:        new(false),
		ReconciliationTimeout:   reconcileTimeout,
	}
}

// forceRevalidatePredicate fires Reconcile when the
// `arete.io/force-revalidate` annotation changes value. Combined with
// GenerationChangedPredicate via predicate.Or so we still ignore other
// metadata changes (labels, owner references, status sub-resource).
//
// Without this, an operator running
//
//	kubectl annotate br foo arete.io/force-revalidate=$(date -u +%FT%TZ)
//
// would not wake the reconciler until the next probeInterval (default
// 10 min) since annotations don't bump generation.
type forceRevalidatePredicate struct {
	predicate.Funcs
}

func (forceRevalidatePredicate) Create(e event.CreateEvent) bool {
	// Don't trigger on create — the For-watch's GenerationChangedPredicate
	// already covers the create case via its own Create handler.
	return false
}

func (forceRevalidatePredicate) Update(e event.UpdateEvent) bool {
	if e.ObjectOld == nil || e.ObjectNew == nil {
		return false
	}
	oldRev := e.ObjectOld.GetAnnotations()[aretev1alpha1.AnnotationForceRevalidate]
	newRev := e.ObjectNew.GetAnnotations()[aretev1alpha1.AnnotationForceRevalidate]
	if oldRev != newRev {
		return true
	}
	oldE4 := e.ObjectOld.GetAnnotations()[aretev1alpha1.AnnotationForceE4]
	newE4 := e.ObjectNew.GetAnnotations()[aretev1alpha1.AnnotationForceE4]
	return oldE4 != newE4
}

func (forceRevalidatePredicate) Delete(e event.DeleteEvent) bool {
	return false
}

func (forceRevalidatePredicate) Generic(e event.GenericEvent) bool {
	return false
}
