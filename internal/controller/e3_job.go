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
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

const labelLevelE3 = "e3"

// listE3Jobs returns all E3 Jobs for the BackupRepository.
func (r *BackupRepositoryReconciler) listE3Jobs(
	ctx context.Context, br *aretev1alpha1.BackupRepository,
) ([]batchv1.Job, error) {
	return r.listValidationJobs(ctx, r.Client, br, labelLevelE3)
}

// e3JobName produces a deterministic name unique per (BR, time-bucket).
func e3JobName(br *aretev1alpha1.BackupRepository) string {
	now := time.Now().UTC().Format("20060102-1504")
	hash := sha256.Sum256(fmt.Appendf(nil, "%s-e3-%d-%s", br.Name, br.Generation, now))
	short := hex.EncodeToString(hash[:4])
	base := fmt.Sprintf("arete-e3-%s", br.Name)
	if len(base) > 40 {
		base = base[:40]
	}
	return fmt.Sprintf("%s-%s", base, short)
}

// errNoSample says that a sampled retrieval cannot start yet, because there is
// no full listing to draw the sample from.
var errNoSample = errors.New("no listing to draw the sample from")

// listFunc returns the full listing made in this reconcile, and makes it on
// the first call. The error is errListingQueued or errListingHeldBack when
// the repository may not be listed now.
type listFunc func() (*fullListing, error)

// unusedListing is a listing made for an E3 Job that has not been created.
type unusedListing struct {
	listing    *fullListing
	at         time.Time
	uid        types.UID // of the BackupRepository
	generation int64
}

// listOnceFor returns a listFunc that keeps the listing until a Job was created
// from it. As long as the Job is refused, E3 stays due on every probe, and that
// must not list the whole repository every time. A listing older than
// inventoryRetryInterval, or from before a change of the spec, is made again.
func (r *BackupRepositoryReconciler) listOnceFor(br *aretev1alpha1.BackupRepository, list listFunc) listFunc {
	return func() (*fullListing, error) {
		if v, ok := r.unusedListings.Load(br.Name); ok {
			u := v.(unusedListing)
			if u.uid == br.UID && u.generation == br.Generation && time.Since(u.at) < inventoryRetryInterval {
				return u.listing, nil
			}
		}
		l, err := list()
		if err == nil && len(l.walSample) > 0 { // finding no segments costs no listing
			r.unusedListings.Store(br.Name, unusedListing{l, time.Now(), br.UID, br.Generation})
		}
		return l, err
	}
}

// spawnE3Job creates an E3 sampled-retrieval Job. For wal-g, the sample is
// drawn from a full listing of the repository, which list provides; for
// restic the Job uses restic's own `--read-data-subset` random sampling and
// list is not called.
func (r *BackupRepositoryReconciler) spawnE3Job(
	ctx context.Context, br *aretev1alpha1.BackupRepository, list listFunc,
) (*batchv1.Job, error) {
	// Before the listing, because without an image there will be no Job.
	if _, err := r.validatorImageFor(br.Spec.Format); err != nil {
		return nil, err
	}
	cmd, args, env, err := e3CommandArgsEnv(br, r.listOnceFor(br, list))
	if err != nil {
		return nil, err
	}
	job, err := r.newValidationJob(br, validatorRun{
		level:    labelLevelE3,
		jobName:  e3JobName(br),
		command:  cmd,
		args:     args,
		env:      env,
		deadline: jobActiveDeadline,
	})
	if err != nil {
		return nil, err
	}
	if err := r.submitValidationJob(ctx, job); err != nil {
		return nil, err
	}
	r.unusedListings.Delete(br.Name)
	return job, nil
}

// e3CommandArgsEnv builds per-format Job invocation parameters.
func e3CommandArgsEnv(
	br *aretev1alpha1.BackupRepository, list listFunc,
) (cmd, args []string, env []corev1.EnvVar, err error) {
	// The CRD requires the count whenever the interval is set, but an object
	// stored before that rule existed may lack it. Refuse; do not dereference.
	if br.Spec.SampledRetrievalObjects == nil {
		return nil, nil, nil, errors.New(
			"spec.sampledRetrievalObjects is required when sampledRetrievalInterval is set")
	}
	baseEnv := validatorEnv(br.Spec)
	target := int(*br.Spec.SampledRetrievalObjects)

	switch br.Spec.Format {
	case aretev1alpha1.BackupFormatWalg:
		listing, err := list()
		if err != nil {
			return nil, nil, nil, fmt.Errorf("%w: %w", errNoSample, err)
		}
		samples := listing.walSample
		if len(samples) == 0 {
			return nil, nil, nil, fmt.Errorf("no WAL segments to sample")
		}
		return []string{"sh", "-c"}, []string{e3WalgScript(samples, "/tmp")}, baseEnv, nil

	case aretev1alpha1.BackupFormatRestic:
		// restic --read-data-subset accepts size-bytes form; approximate
		// `target` packs as `target * 16M` (typical pack size). Bounded
		// cost; restic picks packs randomly until it hits the byte cap.
		//
		// --retry-lock 15m: lock contention should never be a failure
		// reason — only genuine "lock never clears" should fail. In
		// practice E3 races with VolSync mover backups (different
		// source, exclusive lock for the upload duration). See
		// jobActiveDeadline for the upper bound.
		approxBytes := target * 16
		subset := fmt.Sprintf("%dM", approxBytes)
		script := "export RESTIC_CACHE_DIR=/tmp && "
		if autoCleanStaleLocks(br) {
			// See e2CommandFor for the safety rationale: `restic unlock`
			// default semantics only remove locks past the 30 min stale
			// window, never live ones.
			script += "restic --retry-lock 15m unlock || true && "
		}
		script += "restic --retry-lock 15m check --read-data-subset " + subset
		return []string{"sh", "-c"}, []string{script}, baseEnv, nil
	}
	return nil, nil, nil, fmt.Errorf("E3 not implemented for format %q", br.Spec.Format)
}

// walgSample is a WAL segment to fetch at E3.
type walgSample struct {
	walgSegment
	// first is set for the lowest archived segment of its timeline.
	first bool
}

// e3FailedSegment finds the segment in the last line of a failed e3WalgScript.
var e3FailedSegment = regexp.MustCompile(`WAL segment ([0-9A-F]{24}): `)

// deletedByRetention reports whether a WAL segment is gone from the store and
// no base backup needs it. Retention deletes the WAL in front of the oldest
// base backup that is not permanent. For a permanent one it keeps the WAL
// written while that backup was taken.
func (s walgStore) deletedByRetention(ctx context.Context, segment walgSegment) (bool, error) {
	exists := false
	if err := s.list(ctx, walgWALDir+segment.String(), "", func(suffix string, _ minio.ObjectInfo) {
		_, ok := parseWalgSegment(segment.String() + suffix)
		exists = exists || ok
	}); err != nil || exists {
		return false, err
	}
	backups, err := s.backups(ctx)
	if err != nil || len(backups) == 0 {
		return false, err
	}
	for _, b := range backups {
		start, ok := walgBackupStart(b.name)
		if ok && (segment.timeline < start.timeline ||
			cmp.Or(cmp.Compare(segment.high, start.high), cmp.Compare(segment.low, start.low)) < 0) {
			continue // written before the backup
		}
		var backup struct {
			Permanent bool   `json:"is_permanent"`
			StartLSN  uint64 `json:"start_lsn"`
			FinishLSN uint64 `json:"finish_lsn"`
		}
		body, err := getObjectBody(ctx, s.client, s.bucket, s.prefix+walgBackupDir+b.name+"/metadata.json")
		if err != nil && s3ErrorCode(err) != minio.NoSuchKey {
			return false, fmt.Errorf("read the metadata of base backup %s: %w", b.name, err)
		}
		// Without readable metadata the backup counts as an ordinary one.
		if json.Unmarshal(body, &backup) != nil || !backup.Permanent {
			return false, nil
		}
		sizes, err := s.segmentSizes(start, backup.StartLSN)
		if err != nil || segment.number(sizes[0]) <= backup.FinishLSN/sizes[0] {
			return false, nil
		}
	}
	return true, nil
}

// e3WalgScript builds the shell script that fetches the samples one after the
// other into workDir and checks that each one is the segment it claims to be.
// The first that is not ends the script with a line naming the segment and
// the reason.
//
// wal-g cannot be relied on to notice a bad segment. When decryption or
// decompression fails half-way it leaves the part it has already written in
// place, and it checks the content of prefetched segments only. PostgreSQL
// starts every segment with a header that states the segment's timeline,
// position and size, so the script compares those with the name asked for:
//
//   - the length is the segment size stated in the header,
//   - the first two bytes are a WAL page magic, flagged as a segment start,
//   - the position in the header is the position in the name,
//   - the timeline in the header is the one in the name. Only the first
//     segment of a timeline may state an older one, because PostgreSQL copies
//     its beginning from the timeline it branched off.
//
// This proves that the sampled segments can be downloaded, decrypted and
// decompressed to their full length and are filed under the right name. It
// does not verify the checksums of the records inside, says nothing about
// segments that were not sampled, and does not prove that they belong to the
// same database cluster as the base backup.
//
// Each segment gets two attempts. wal-g tries the known suffixes one after
// the other and gives up on any answer other than "not found". Some S3 front
// ends answer the first request for a key that does not exist with 403 and
// only the following ones with 404.
//
// WALG_DOWNLOAD_CONCURRENCY=1 turns off wal-g's prefetching, which would
// download the segments that follow each sample in the background.
//
// Kubernetes treats "$$" in arguments as an escape, so the script avoids it.
func e3WalgScript(samples []walgSample, workDir string) string {
	names := make([]string, 0, len(samples))
	var firsts strings.Builder
	for _, s := range samples {
		names = append(names, s.String())
		if s.first {
			firsts.WriteString(s.String() + " ")
		}
	}
	return fmt.Sprintf(`work='%s'; firsts=' %s'
# check <segment>: print why $work/seg is not that segment, or nothing.
check() {
  if [ ! -s "$work/seg" ]; then echo "not fetched, wal-g says: $(tail -n 1 "$work/log")"; return; fi
  length=$(wc -c < "$work/seg")
  # The header as 32-bit little-endian numbers: magic and flags, timeline,
  # position (low, high), two more, system identifier (2), segment size.
  set -- "$1" $(od -An -v -tu4 -N36 "$work/seg")
  if [ $# -ne 10 ]; then echo "only $length bytes long"; return; fi
  magic=$(($2 %% 65536 / 256)); long=$(($2 / 131072 %% 2))
  if [ $magic -lt 208 ] || [ $magic -gt 223 ] || [ $long -ne 1 ]; then echo "does not start with a WAL segment header"; return; fi
  if [ $length -ne ${10} ]; then echo "$length bytes long instead of ${10}"; return; fi
  low=${1#????????????????}; high=${1#????????}; high=${high%%????????}; timeline=${1%%????????????????}
  if [ $5 -ne $((0x$high)) ] || [ $4 -ne $((0x$low * length)) ]; then
    echo "holds WAL position $(printf '%%X/%%08X' $5 $4), which belongs to another segment"; return
  fi
  [ $3 -eq $((0x$timeline)) ] && return
  case "$firsts" in *" $1 "*) [ $3 -gt 0 ] && [ $3 -lt $((0x$timeline)) ] && return ;; esac
  echo "belongs to timeline $(printf '%%08X' $3)"
}
for s in %s; do
  echo "fetching $s"
  for attempt in 1 2; do
    rm -f "$work/seg"
    WALG_DOWNLOAD_CONCURRENCY=1 wal-g wal-fetch "$s" "$work/seg" > "$work/log" 2>&1
    problem=$(check "$s")
    [ -z "$problem" ] && break
  done
  rm -f "$work/seg"
  if [ -n "$problem" ]; then echo "WAL segment $s: $problem"; exit 1; fi
done
echo "OK %d WAL segments verified"
`, workDir, firsts.String(), strings.Join(names, " "), len(samples))
}
