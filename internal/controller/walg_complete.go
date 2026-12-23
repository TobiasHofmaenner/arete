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
	"fmt"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

// walgCheckTimeout bounds what probeWalg adds to a probe. Most of it is one
// listing of the WAL behind the newest base backup. A store that stops
// answering is given up after storeSilence.
const walgCheckTimeout = 10 * time.Minute

// walgCheck is the outcome of a completeness check. The condition is kept
// here and not only in status, so that a status patch that failed does not
// leave an older verdict standing until the next check.
type walgCheck struct {
	condition *metav1.Condition
	// backup is the base backup the check was about.
	backup string
	// settled means nothing is expected to change until the next base backup.
	settled bool
	// awaitsWAL means the archive did not reach the end of the backup yet, so
	// the next segment may change the result.
	awaitsWAL bool
	// at is when the check ran, zero if that is not known.
	at time.Time
	// since is when the checks began to give the result they still give.
	since      time.Time
	generation int64
	location   string
}

// probeWalg adds to an E1 probe what only wal-g repositories have: the newest
// archived WAL segment (one short listing on every probe) and the BackupComplete
// condition (checked on the E2 schedule, see walgCheck.due). forcedAt is the
// time of a force-revalidate annotation, zero without one.
//
// The check lists all WAL behind the newest base backup. That is less than the
// repository, but can be a large part of it, so it takes its turn in the queue
// of the full listings. A true result says that it is still waiting there. The
// turn ends when Reconcile returns, on every path.
func (r *BackupRepositoryReconciler) probeWalg(
	ctx context.Context, br *aretev1alpha1.BackupRepository, creds S3Credentials,
	p *probeResult, forcedAt, now time.Time,
) (queued bool) {
	if br.Spec.Format != aretev1alpha1.BackupFormatWalg {
		return false
	}
	log := logf.FromContext(ctx)
	last := r.lastWalgCheck(br, now)
	br.Status.LastCompletenessCheckAt = last.checkedAt()
	p.NewestWALSegment = br.Status.ObservedNewestWALSegment
	p.BackupComplete = last.condition
	if !p.Reachable || p.BackupStateErr != nil {
		return false // nothing new can be learned; Reachable or BackupCurrent says why
	}
	if p.LatestBackup == nil {
		p.NewestWALSegment = nil
		p.BackupComplete = condUnknown(aretev1alpha1.ReasonRepositoryEmpty, "there is no base backup to check")
		r.walgChecks.Delete(br.Name)
		return false
	}
	client, err := buildS3Client(br.Spec.S3, creds)
	if err != nil {
		return false // the probe built the same client a moment ago
	}
	store := newWalgStore(client, br.Spec)
	checkCtx, cancel := context.WithTimeout(ctx, walgCheckTimeout)
	defer cancel()

	// Behind the segment that was the newest one last time there is only what
	// has been archived since. When not even that segment is left, or none is
	// known yet, the search starts at the base backup, which is as long a
	// listing as the check makes.
	found := false
	var listErr error
	checkDue := last.due(br, p.LatestBackup.Name, forcedAt, now)
	lookFrom := func(from walgSegment) {
		var newest *archivedSegment
		if newest, listErr = store.newestSegment(checkCtx, from); newest != nil {
			p.NewestWALSegment = &aretev1alpha1.WALSegmentStatus{
				Name: newest.String(), ArchivedAt: metav1.NewTime(newest.at),
			}
			// Most new segments only prolong the archive. The result can change
			// when the backup waits for them, or when a new timeline begins.
			if last.awaitsWAL && newest.walgSegment != from || newest.timeline != from.timeline {
				checkDue = true
			}
		}
		found = newest != nil
	}
	// putOff keeps the check due until it has run, whatever asked for it.
	putOff := func() {
		if checkDue {
			last.settled, last.since = false, last.at // no pause
			r.walgChecks.Store(br.Name, last)
		}
	}
	// unreadable reports that the WAL cannot be listed. The previous newest
	// segment stays, but a store that does not answer now must not pass for a
	// complete one, and the check would only fail in the same way.
	unreadable := func() bool {
		log.Error(listErr, "listing the newest WAL segment failed; keeping the previous one")
		putOff()
		p.BackupComplete = replaceResult(last.condition, walgUndetermined(p.LatestBackup.Name, listErr))
		return false
	}

	if known := p.NewestWALSegment; known != nil {
		if from, ok := parseWalgSegment(known.Name); ok {
			lookFrom(from)
		}
	}
	if listErr != nil {
		return unreadable()
	}
	if found && !checkDue {
		return false
	}
	if !r.listings.start(br.Name) {
		log.Info("the check of the newest base backup is due; waiting for its turn")
		putOff()
		p.BackupComplete = last.expired(br, now)
		return true
	}
	if !found {
		if from, ok := walgBackupStart(p.LatestBackup.Name); ok {
			lookFrom(from)
		}
		if listErr != nil {
			return unreadable()
		}
		if !found {
			p.NewestWALSegment = nil
		}
	}
	if !checkDue {
		return false
	}

	check := store.checkNewestBackup(checkCtx, now)
	check.condition = replaceResult(last.condition, check.condition)
	check.at, check.since, check.generation, check.location = now, now, br.Generation, last.location
	if check.condition.Message == last.condition.Message {
		check.since = last.since
	}
	r.walgChecks.Store(br.Name, check)
	br.Status.LastCompletenessCheckAt = check.checkedAt()
	p.BackupComplete = check.condition
	return false
}

// lastWalgCheck returns the last completeness check of the repository br points
// at now: from memory, or after a restart what status says about it. Its
// condition is Unknown before the first one.
func (r *BackupRepositoryReconciler) lastWalgCheck(br *aretev1alpha1.BackupRepository, now time.Time) walgCheck {
	location := repositoryLocation(br.Spec)
	if v, ok := r.walgChecks.Load(br.Name); ok && v.(walgCheck).location == location {
		return v.(walgCheck)
	}
	check := walgCheck{since: now, generation: br.Generation, location: location}
	if at := br.Status.LastCompletenessCheckAt; at != nil && !forceTimestampInFuture(at.Time, now) {
		check.at = at.Time
	}
	check.condition = preservedCondition(br, aretev1alpha1.ConditionBackupComplete)
	if c := check.condition; c == nil || c.Status == metav1.ConditionTrue && check.at.IsZero() {
		// Never checked, or good, but nothing says since when.
		check.condition = condUnknown(aretev1alpha1.ReasonLayerTwoNotYetAvailable,
			"the files of the newest base backup have not been checked yet")
	}
	r.walgChecks.Store(br.Name, check)
	return check
}

// checkedAt is the time of the check as it is written to status.
func (c walgCheck) checkedAt() *metav1.Time {
	if c.at.IsZero() {
		return nil
	}
	return new(metav1.NewTime(c.at))
}

// due reports whether the newest base backup should be checked again. The
// check costs more than a probe should every few minutes. It runs
//   - on the first probe after a start or after the spec changed,
//   - when a newer base backup has finished,
//   - when an operator forces a validation,
//   - and otherwise after a pause.
//
// probeWalg adds the arrival of WAL that can change the result.
func (c walgCheck) due(br *aretev1alpha1.BackupRepository, newest string, forcedAt, now time.Time) bool {
	return c.generation != br.Generation || c.backup != newest ||
		!c.at.After(forcedAt) || now.Sub(c.at) >= c.pause(br.Spec.MetadataValidationInterval.Duration)
}

// pause is how long after a check the next one is due. A plain "complete"
// stands for the interval. Any other result is checked again after as long as
// it has lasted, so the pause doubles from check to check up to the interval.
func (c walgCheck) pause(interval time.Duration) time.Duration {
	if c.settled {
		return interval
	}
	return min(interval, c.at.Sub(c.since))
}

// expired returns the condition while the next check waits for its turn. The
// last answer stands as long as a good result of a validation Job would (see
// validationLevel.validUntil), then it is Unknown.
func (c walgCheck) expired(br *aretev1alpha1.BackupRepository, now time.Time) *metav1.Condition {
	allowance := br.Spec.MetadataValidationInterval.Duration + br.Spec.ProbeInterval.Duration + acceptedWait
	if c.condition.Status != metav1.ConditionTrue || now.Sub(c.at) <= allowance {
		return c.condition
	}
	return condUnknown(aretev1alpha1.ReasonValidationOverdue, fmt.Sprintf(
		"no check has finished since %s; the next one waits for the listings of other repositories", stamp(c.at)))
}

// checkNewestBackup verifies that the newest base backup can be restored as
// far as names and sizes tell: all its files exist, and the WAL is present
// from the backup's start to the newest archived segment.
//
// Only the newest base backup is judged. Retention deletes a backup only once
// a newer one exists, so the files the check looks at are not deleted while
// it stays the newest. A result other than True therefore counts only if that
// is still so afterwards; otherwise the check starts again.
func (s walgStore) checkNewestBackup(ctx context.Context, now time.Time) walgCheck {
	const attempts = 3
	for range attempts {
		backups, err := s.backups(ctx)
		if err != nil {
			return walgCheck{condition: walgUndetermined("", err)}
		}
		if len(backups) == 0 {
			return walgCheck{condition: condUnknown(aretev1alpha1.ReasonRepositoryEmpty, "there is no base backup to check")}
		}
		newest := backups[0]
		check := s.checkBackup(ctx, newest, now)
		if check.condition.Status == metav1.ConditionTrue {
			return check
		}
		after, err := s.backups(ctx)
		if err != nil {
			return walgCheck{condition: walgUndetermined(newest.name, err), backup: newest.name}
		}
		if len(after) == 0 || after[0].name != newest.name {
			continue
		}
		if check.condition.Reason == aretev1alpha1.ReasonWALNotYetArchived && len(backups) > 1 {
			check = s.checkPrevious(ctx, check, backups[1], now)
		}
		return check
	}
	return walgCheck{condition: condUnknown(aretev1alpha1.ReasonBackupStateUnreadable,
		"the newest base backup changed during every attempt to check it")}
}

// checkPrevious decides what holds while the newest base backup still waits
// for its last WAL segment. Until that arrives the backup before it is the
// one to restore from. If that one is complete the repository is fine. If not,
// it may just be on its way out, so the answer stays Unknown.
func (s walgStore) checkPrevious(
	ctx context.Context, waiting walgCheck, previous walgBackup, now time.Time,
) walgCheck {
	check := s.checkBackup(ctx, previous, now)
	if check.condition.Status == metav1.ConditionTrue {
		waiting.condition = condTrue(aretev1alpha1.ReasonProbeSucceeded,
			check.condition.Message+". "+waiting.condition.Message)
	}
	return waiting
}

func (s walgStore) checkBackup(ctx context.Context, backup walgBackup, now time.Time) walgCheck {
	out := walgCheck{backup: backup.name}
	fail := func(err error) walgCheck {
		out.condition = walgUndetermined(backup.name, err)
		return out
	}
	var info walgRestoreInfo
	if err := s.sentinel(ctx, backup.name, &info); err != nil {
		return fail(err)
	}
	missing, files, err := s.missingFiles(ctx, backup.name, info)
	if err != nil {
		return fail(err)
	}
	if len(missing) > 0 {
		out.condition = condFalse(aretev1alpha1.ReasonBackupFilesMissing,
			fmt.Sprintf("base backup %s cannot be restored, missing: %s", backup.name, firstFew(missing, ", ")))
		return out
	}
	wal, err := s.walContinuity(ctx, backup, info, now)
	if err != nil {
		return fail(err)
	}
	out.awaitsWAL = wal.short
	switch {
	case len(wal.broken) > 0:
		out.condition = condFalse(aretev1alpha1.ReasonWALSegmentsMissing,
			fmt.Sprintf("base backup %s: %s", backup.name, firstFew(wal.broken, ". ")))
	case len(wal.pending) > 0:
		out.condition = condUnknown(aretev1alpha1.ReasonWALNotYetArchived,
			fmt.Sprintf("base backup %s waits for its WAL: %s", backup.name, firstFew(wal.pending, ". ")))
	case wal.unproven != "":
		out.condition = condUnknown(aretev1alpha1.ReasonTimelineStartUnknown,
			fmt.Sprintf("base backup %s: %s. The next base backup settles this", backup.name, wal.unproven))
	default:
		message := fmt.Sprintf("base backup %s has all its files (%d tar parts), WAL is archived from %s to %s (%d segments)",
			backup.name, files, wal.first, wal.last, wal.count)
		if len(wal.late) > 0 {
			message += ". Still awaited: " + firstFew(wal.late, ". ")
		}
		out.condition = condTrue(aretev1alpha1.ReasonProbeSucceeded, message)
		out.settled = len(wal.late) == 0
	}
	return out
}

// walContinuity checks the WAL from the start of the backup to the newest
// archived segment.
func (s walgStore) walContinuity(
	ctx context.Context, backup walgBackup, info walgRestoreInfo, now time.Time,
) (walgContinuity, error) {
	name, ok := walgBackupStart(backup.name)
	if !ok || info.LSN == nil {
		return walgContinuity{}, fmt.Errorf("the backup name or its sentinel does not tell where the backup starts")
	}
	start := *info.LSN
	sizes, err := s.segmentSizes(name, start)
	if err != nil {
		return walgContinuity{}, err
	}
	archive, err := s.archive(ctx, name)
	if err != nil {
		return walgContinuity{}, err
	}
	span := walgSpan{
		timeline: name.timeline, start: start, finish: info.FinishLSN, completed: backup.completed,
	}
	wal, err := archive.continuity(span, sizes[0], now)
	if err == nil && len(wal.broken) == 0 {
		return wal, nil
	}
	// The name may fit several sizes. A gap that exists with one of them only
	// proves nothing except that the size has to be configured.
	for _, size := range sizes[1:] {
		other, otherErr := archive.continuity(span, size, now)
		if otherErr == nil && len(other.broken) == 0 {
			return walgContinuity{}, fmt.Errorf("the WAL segment size is ambiguous (%d or %d MiB); "+
				"set WALG_PG_WAL_SIZE in spec.s3.extraEnv as the producer does", sizes[0]>>20, size>>20)
		}
	}
	return wal, err
}

// walgUndetermined is the condition for a check that could not be completed.
// It is never True or False: nothing was found out.
func walgUndetermined(backup string, err error) *metav1.Condition {
	subject := "the newest base backup"
	if backup != "" {
		subject = "base backup " + backup
	}
	return condUnknown(aretev1alpha1.ReasonBackupStateUnreadable,
		fmt.Sprintf("could not check %s: %v", subject, err))
}

// firstFew joins the first three entries and says how many more there are.
func firstFew(entries []string, separator string) string {
	const limit = 3
	if len(entries) <= limit {
		return strings.Join(entries, separator)
	}
	return fmt.Sprintf("%s%sand %d more", strings.Join(entries[:limit], separator), separator, len(entries)-limit)
}
