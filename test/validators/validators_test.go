//go:build e2e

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

package validators

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

const (
	restic = aretev1alpha1.BackupFormatRestic
	walg   = aretev1alpha1.BackupFormatWalg

	True    = metav1.ConditionTrue
	False   = metav1.ConditionFalse
	Unknown = metav1.ConditionUnknown
)

func TestRestic_Sound(t *testing.T) {
	h := start(t, restic)
	h.produce()
	br := h.validate(aretev1alpha1.AnnotationForceE4)
	h.want(br, aretev1alpha1.ConditionMetadataValid, True, aretev1alpha1.ReasonProbeSucceeded)
	h.want(br, aretev1alpha1.ConditionSampledIntegrityValid, True, aretev1alpha1.ReasonProbeSucceeded)
	h.want(br, aretev1alpha1.ConditionFullRetrievalCompleted, True, aretev1alpha1.ReasonProbeSucceeded)
	h.want(br, aretev1alpha1.ConditionHealthy, True, aretev1alpha1.ReasonProbeSucceeded)
	if br.Status.ClaimedLatestBackup == nil || br.Status.ClaimedLatestBackup.UncompressedSizeBytes == nil {
		t.Errorf("the newest snapshot was not read from restic's output: %+v", br.Status.ClaimedLatestBackup)
	}
	if len(h.faults) > 0 {
		t.Errorf("a sound repository was called bad on the way: %q", h.faults)
	}
}

func TestRestic_DamagedPack(t *testing.T) {
	h := start(t, restic)
	h.produce()
	h.want(h.validate(aretev1alpha1.AnnotationForceE4), aretev1alpha1.ConditionHealthy, True, "")

	damage(t, h.largest("data"))
	br := h.validate(aretev1alpha1.AnnotationForceE4)
	h.want(br, aretev1alpha1.ConditionFullRetrievalCompleted, False, aretev1alpha1.ReasonFullRetrievalFailed)
	h.want(br, aretev1alpha1.ConditionHealthy, False, "")
}

func TestRestic_MissingPack(t *testing.T) {
	h := start(t, restic)
	h.produce()
	if err := os.Remove(h.largest("data")); err != nil {
		t.Fatal(err)
	}
	h.want(h.validate(""), aretev1alpha1.ConditionMetadataValid, False, aretev1alpha1.ReasonMetadataValidationFailed)
}

func TestRestic_WrongPassword(t *testing.T) {
	h := start(t, restic)
	h.produce()
	h.secret["RESTIC_PASSWORD"] = "another"
	br := h.validate("")
	h.want(br, aretev1alpha1.ConditionMetadataValid, False, aretev1alpha1.ReasonMetadataValidationFailed)
}

// A lock says nothing about the backups: the last proof stands, and without
// one there is no answer.
func TestRestic_ForeignLock(t *testing.T) {
	h := start(t, restic)
	h.produce()
	unlock := h.lock()
	h.want(h.validate(""), aretev1alpha1.ConditionMetadataValid, Unknown, aretev1alpha1.ReasonRepositoryLocked)
	unlock()
	h.want(h.validate(aretev1alpha1.AnnotationForceRevalidate), aretev1alpha1.ConditionMetadataValid, True, "")
	h.lock()
	br := h.validate(aretev1alpha1.AnnotationForceRevalidate)
	h.want(br, aretev1alpha1.ConditionMetadataValid, True, "")
	h.want(br, aretev1alpha1.ConditionHealthy, True, "")
}

func TestWalg_Sound(t *testing.T) {
	h := start(t, walg)
	h.produce()
	br := h.validate(aretev1alpha1.AnnotationForceE4)
	for _, condition := range []string{
		aretev1alpha1.ConditionBackupComplete, aretev1alpha1.ConditionMetadataValid,
		aretev1alpha1.ConditionSampledIntegrityValid, aretev1alpha1.ConditionFullRetrievalCompleted,
		aretev1alpha1.ConditionHealthy,
	} {
		h.want(br, condition, True, aretev1alpha1.ReasonProbeSucceeded)
	}
	if len(h.faults) > 0 {
		t.Errorf("a sound repository was called bad on the way: %q", h.faults)
	}
}

func TestWalg_MissingSegment(t *testing.T) {
	h := start(t, walg)
	h.produce()
	h.want(h.validate(""), aretev1alpha1.ConditionHealthy, True, "")

	// A gap counts once the segment behind it has been there for an hour.
	segments := h.segments()
	if err := os.Remove(segments[len(segments)-2]); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(segments[len(segments)-1], old, old); err != nil {
		t.Fatal(err)
	}
	br := h.validate(aretev1alpha1.AnnotationForceRevalidate)
	h.want(br, aretev1alpha1.ConditionBackupComplete, False, aretev1alpha1.ReasonWALSegmentsMissing)
	h.want(br, aretev1alpha1.ConditionHealthy, False, "")
}

func TestWalg_DamagedSegment(t *testing.T) {
	h := start(t, walg)
	h.produce()
	for _, segment := range h.segments() {
		damage(t, segment)
	}
	br := h.validate("")
	h.want(br, aretev1alpha1.ConditionSampledIntegrityValid, False, aretev1alpha1.ReasonSampledIntegrityFailed)
}

// wal-g tries a file it cannot extract several times, with pauses of minutes.
// It has to give up before the deadline of the Job, or the damage would not be
// reported.
func TestWalg_DamagedTarPart(t *testing.T) {
	t.Parallel() // nearly all of the time are the pauses
	h := start(t, walg)
	h.produce()
	h.extraEnv(map[string]string{"WALG_DOWNLOAD_CONCURRENCY": "1"}) // fewer attempts
	damage(t, h.largest("basebackups_005"))
	br := h.validate(aretev1alpha1.AnnotationForceE4)
	h.want(br, aretev1alpha1.ConditionFullRetrievalCompleted, False, aretev1alpha1.ReasonFullRetrievalFailed)
}

func TestWalg_MissingTarPart(t *testing.T) {
	h := start(t, walg)
	h.produce()
	if err := os.Remove(h.largest("basebackups_005")); err != nil {
		t.Fatal(err)
	}
	// wal-g does not notice it, so only this condition does.
	h.want(h.validate(""), aretev1alpha1.ConditionBackupComplete, False, aretev1alpha1.ReasonBackupFilesMissing)
}

func TestConditional(t *testing.T) {
	h := start(t, restic)
	h.validate("")
	h.wantDecision("on-unused-prefix", "whenEmpty")

	h.produce()
	h.validate(aretev1alpha1.AnnotationForceRevalidate)
	h.wantDecision("on-backups", "whenHealthy")

	if err := os.RemoveAll(h.repository); err != nil {
		t.Fatal(err)
	}
	h.validate(aretev1alpha1.AnnotationForceRevalidate)
	h.wantDecision("on-backups", "whenHealthy")
	// The repository is only counted again after half an hour or more. A new
	// BackupRepository counts at once, and knows nothing of the backups.
	h.declareAgain()
	h.validate("")
	decided := h.wantDecision("on-backups", "whenHealthy")
	if decided.Reason != aretev1alpha1.BRConditionalReasonRepositoryNotNew {
		t.Errorf("Decided = %+v", decided)
	}
}

// largest returns the largest file below a directory of the repository.
func (h *harness) largest(dir string) string {
	h.t.Helper()
	var largest string
	var size int64
	h.walk(dir, func(path string, info fs.FileInfo) {
		if info.Size() > size {
			largest, size = path, info.Size()
		}
	})
	if largest == "" {
		h.t.Fatalf("there is no file below %s", dir)
	}
	return largest
}

// segments returns the archived WAL segments in their order.
func (h *harness) segments() []string {
	h.t.Helper()
	var segments []string
	h.walk("wal_005", func(path string, _ fs.FileInfo) {
		if name, _, _ := strings.Cut(filepath.Base(path), "."); len(name) == 24 && !strings.Contains(path, ".backup.") {
			segments = append(segments, path)
		}
	})
	if len(segments) < 4 {
		h.t.Fatalf("only %d WAL segments are archived", len(segments))
	}
	return segments
}

func (h *harness) walk(dir string, visit func(path string, info fs.FileInfo)) {
	h.t.Helper()
	if err := filepath.WalkDir(filepath.Join(h.repository, dir), func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		info, err := d.Info()
		if err == nil {
			visit(path, info)
		}
		return err
	}); err != nil {
		h.t.Fatal(err)
	}
}

// damage changes a few bytes in the middle of a file and nothing else.
func damage(t *testing.T, path string) {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	middle := content[len(content)/2:][:16]
	for i := range middle {
		middle[i] ^= 0xff
	}
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if _, err := f.WriteAt(middle, int64(len(content)/2)); err != nil {
		t.Fatal(err)
	}
}
