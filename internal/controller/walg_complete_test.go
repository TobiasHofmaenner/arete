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
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

// The tests in this file pin what "the newest base backup is complete" means
// for a wal-g repository, and which normal states must not be mistaken for a
// broken one.

// walgRepo builds a wal-g repository in the fake store. Segments are 16 MiB
// and numbered from 0 on; the numbers stay below 256, so that they are also
// the last eight digits of the name.
type walgRepo struct {
	*fakeS3
	t *testing.T
}

func newWalgRepo(t *testing.T) walgRepo {
	t.Helper()
	return walgRepo{newFakeS3(t), t}
}

func segName(timeline uint32, n uint64) string {
	return walgSegmentAt(timeline, n, defaultSegmentSize).String()
}

// wal archives the segments from..to.
func (w walgRepo) wal(timeline uint32, from, to uint64, at time.Time) {
	for n := from; n <= to; n++ {
		w.put(walgPrefix+"/wal_005/"+segName(timeline, n)+".br", "wal", at)
	}
}

func (w walgRepo) history(timeline uint32, at time.Time) {
	w.put(fmt.Sprintf("%s/wal_005/%08X.history.br", walgPrefix, timeline), "history", at)
}

// partial archives the segment in which a standby left the given timeline.
func (w walgRepo) partial(timeline uint32, n uint64, at time.Time) {
	w.put(walgPrefix+"/wal_005/"+segName(timeline, n)+".partial.br", "wal", at)
}

// promote archives what PostgreSQL does when a standby is promoted in the
// middle of segment n and continues on the given timeline.
func (w walgRepo) promote(timeline uint32, n uint64, at time.Time) {
	w.partial(timeline-1, n, at)
	w.history(timeline, at)
}

// backup stores a complete base backup that starts in the middle of segment
// from and ends in the middle of segment to. extra is added to the sentinel.
func (w walgRepo) backup(timeline uint32, from, to uint64, at time.Time, extra string) string {
	name := "base_" + segName(timeline, from)
	dir := walgPrefix + "/basebackups_005/" + name
	w.put(dir+"/tar_partitions/part_001.tar.br", "0123456789", at)
	w.put(dir+"/tar_partitions/part_003.tar.br", "0123456789", at)
	w.put(dir+"/tar_partitions/backup_label.tar.br", "01234", at)
	w.put(dir+"/tar_partitions/pg_control.tar.br", "01234", at)
	w.put(dir+"/metadata.json", `{}`, at)
	w.put(dir+"/files_metadata.json", `{"Files":{"/base/1/1259":{"IsIncremented":false,"Tags":[1,[2]]}},`+
		`"TarFileSets":{"":null,"part_001.tar.br":["/base/1/1259"],"part_003.tar.br":["/PG_VERSION"],`+
		`"backup_label.tar.br":["backup_label"]},"DatabasesByNames":{}}`, at)
	w.put(dir+"_backup_stop_sentinel.json", fmt.Sprintf(
		`{"Version":2,"PgVersion":160008,"CompressedSize":25,"LSN":%d,"FinishLSN":%d%s}`,
		from*defaultSegmentSize+40, to*defaultSegmentSize+4096, extra), at)
	return name
}

func (w walgRepo) check(now time.Time) walgCheck {
	w.t.Helper()
	spec := w.spec(walgPrefix, aretev1alpha1.BackupFormatWalg)
	return newWalgStore(w.client(w.t), spec).checkNewestBackup(context.Background(), now)
}

func wantCheck(t *testing.T, got walgCheck, status metav1.ConditionStatus, reason string, fragments ...string) {
	t.Helper()
	if got.condition.Status != status || got.condition.Reason != reason {
		t.Fatalf("got %s/%s, want %s/%s\n%s",
			got.condition.Status, got.condition.Reason, status, reason, got.condition.Message)
	}
	for _, f := range fragments {
		if !strings.Contains(got.condition.Message, f) {
			t.Errorf("the message does not mention %q:\n%s", f, got.condition.Message)
		}
	}
}

const (
	condIsTrue    = metav1.ConditionTrue
	condIsFalse   = metav1.ConditionFalse
	condIsUnknown = metav1.ConditionUnknown
)

// The repository of most cases: a backup of the segments 5 to 7 finished at
// t0, and WAL up to segment 20 was archived by t1. It is checked at t2, when
// every upload has long settled.
func TestWalgCheck(t *testing.T) {
	const backupDir = walgPrefix + "/basebackups_005/base_000000010000000000000005"
	seg := func(name string) string { return walgPrefix + "/wal_005/" + name }

	cases := []struct {
		name      string
		change    func(w walgRepo)
		status    metav1.ConditionStatus
		reason    string
		fragments []string
	}{
		{
			name: "complete", change: func(walgRepo) {},
			status: condIsTrue, reason: aretev1alpha1.ReasonProbeSucceeded,
			fragments: []string{"000000010000000000000005 to 000000010000000000000014", "(16 segments)", "(4 tar parts)"},
		},

		// Files of the base backup.
		{
			name: "a tar part is missing", change: func(w walgRepo) { w.remove(backupDir + "/tar_partitions/part_003") },
			status: condIsFalse, reason: aretev1alpha1.ReasonBackupFilesMissing,
			fragments: []string{"base_000000010000000000000005/tar_partitions/part_003.tar.br"},
		},
		{
			name:   "a tar part is empty",
			change: func(w walgRepo) { w.put(backupDir+"/tar_partitions/part_001.tar.br", "", t0) },
			status: condIsFalse, reason: aretev1alpha1.ReasonBackupFilesMissing, fragments: []string{"part_001.tar.br"},
		},
		{
			name: "pg_control is missing", change: func(w walgRepo) { w.remove(backupDir + "/tar_partitions/pg_control") },
			status: condIsFalse, reason: aretev1alpha1.ReasonBackupFilesMissing, fragments: []string{"pg_control.tar"},
		},
		{
			name: "metadata.json is missing", change: func(w walgRepo) { w.remove(backupDir + "/metadata.json") },
			status: condIsFalse, reason: aretev1alpha1.ReasonBackupFilesMissing, fragments: []string{"/metadata.json"},
		},
		{
			name: "files_metadata.json is missing", change: func(w walgRepo) { w.remove(backupDir + "/files_metadata.json") },
			status: condIsFalse, reason: aretev1alpha1.ReasonBackupFilesMissing, fragments: []string{"/files_metadata.json"},
		},
		{
			// Backups over the replication protocol have no list of parts.
			name: "a part no list mentions is missing",
			change: func(w walgRepo) {
				w.put(backupDir+"/files_metadata.json", `{"Files":{}}`, t0)
				w.remove(backupDir + "/tar_partitions/part_003")
			},
			status: condIsFalse, reason: aretev1alpha1.ReasonBackupFilesMissing,
			fragments: []string{"at least one part (20 bytes present, the sentinel records 25)"},
		},
		{
			name: "files metadata switched off",
			change: func(w walgRepo) {
				w.backup(1, 5, 7, t0, `,"FilesMetadataDisabled":true`)
				w.remove(backupDir + "/files_metadata.json")
			},
			status: condIsTrue, reason: aretev1alpha1.ReasonProbeSucceeded,
		},

		// Delta backups are restored on top of the backups they build on.
		{
			name: "delta backup with a complete base",
			change: func(w walgRepo) {
				w.backup(1, 9, 10, t1, `,"DeltaFrom":"base_000000010000000000000005","DeltaCount":1`)
			},
			status: condIsTrue, reason: aretev1alpha1.ReasonProbeSucceeded, fragments: []string{"(8 tar parts)"},
		},
		{
			name: "the base of a delta backup lacks a part",
			change: func(w walgRepo) {
				w.backup(1, 9, 10, t1, `,"DeltaFrom":"base_000000010000000000000005","DeltaCount":1`)
				w.remove(backupDir + "/tar_partitions/part_001")
			},
			status: condIsFalse, reason: aretev1alpha1.ReasonBackupFilesMissing,
			fragments: []string{"base_000000010000000000000009 cannot", "base_000000010000000000000005/tar_partitions/part_001"},
		},
		{
			name: "the base of a delta backup is gone",
			change: func(w walgRepo) {
				w.backup(1, 9, 10, t1, `,"DeltaFrom":"base_000000010000000000000005","DeltaCount":1`)
				w.remove(backupDir)
			},
			status: condIsFalse, reason: aretev1alpha1.ReasonBackupFilesMissing,
			fragments: []string{"base_000000010000000000000005_backup_stop_sentinel.json, the base of delta backup"},
		},
		{
			name: "delta backups that refer to each other",
			change: func(w walgRepo) {
				w.backup(1, 5, 7, t0, `,"DeltaFrom":"base_000000010000000000000009"`)
				w.backup(1, 9, 10, t1, `,"DeltaFrom":"base_000000010000000000000005"`)
			},
			status: condIsFalse, reason: aretev1alpha1.ReasonBackupFilesMissing,
			fragments: []string{"a full backup under the delta backups"},
		},

		// WAL the backup needs to become consistent.
		{
			name: "the first segment is missing", change: func(w walgRepo) { w.remove(seg("000000010000000000000005")) },
			status: condIsFalse, reason: aretev1alpha1.ReasonWALSegmentsMissing,
			fragments: []string{"WAL segment 000000010000000000000005 is missing", "cannot be restored"},
		},
		{
			name: "the last needed segments were never archived", change: func(w walgRepo) { w.remove(seg("")); w.wal(1, 5, 5, t0) },
			status: condIsFalse, reason: aretev1alpha1.ReasonWALSegmentsMissing,
			fragments: []string{"WAL segments 000000010000000000000006 to 000000010000000000000007 (2) are missing", "cannot be restored"},
		},

		// WAL behind the backup.
		{
			name: "a gap behind the backup",
			change: func(w walgRepo) {
				for n := uint64(10); n <= 12; n++ {
					w.remove(seg(segName(1, n)))
				}
			},
			status: condIsFalse, reason: aretev1alpha1.ReasonWALSegmentsMissing,
			fragments: []string{
				"WAL segments 00000001000000000000000A to 00000001000000000000000C (3) are missing",
				"although 00000001000000000000000D is archived", "ends before the gap without an error",
			},
		},
		{
			name: "other files do not stand in for a segment",
			change: func(w walgRepo) {
				gone := segName(1, 10)
				w.remove(seg(gone))
				for _, suffix := range []string{".json", "_delta.br", ".partial.br", ".00000028.backup.br", ".br.tmp"} {
					w.put(seg(gone+suffix), "x", t0)
				}
				w.put(seg(strings.ToLower(gone)+".br"), "x", t0)
			},
			status: condIsFalse, reason: aretev1alpha1.ReasonWALSegmentsMissing,
			fragments: []string{"WAL segment 00000001000000000000000A is missing"},
		},
		{
			name: "other files are no reason for alarm",
			change: func(w walgRepo) {
				w.put(seg("000000010000000000000030_delta.br"), "x", t0)
				w.put(seg("000000010000000000000040.partial.br"), "x", t0)
				w.put(seg("00000001000000000000001.json"), "x", t0)
				w.put(seg("000000010000000000000005.lz4"), "a second copy", t0)
			},
			status: condIsTrue, reason: aretev1alpha1.ReasonProbeSucceeded, fragments: []string{"(16 segments)"},
		},
		{
			name: "every compression suffix is a segment",
			change: func(w walgRepo) {
				for i, suffix := range []string{"", ".gz", ".lz4", ".lzma", ".lzo", ".zst"} {
					w.remove(seg(segName(1, uint64(5+i))))
					w.put(seg(segName(1, uint64(5+i))+suffix), "x", t0)
				}
			},
			status: condIsTrue, reason: aretev1alpha1.ReasonProbeSucceeded, fragments: []string{"(16 segments)"},
		},

		// Timelines. A promotion happens inside a segment: the old timeline ends
		// with a partial copy of it, the new one begins with a full copy.
		{
			name: "a timeline switch",
			change: func(w walgRepo) {
				w.partial(1, 21, t1)
				w.history(2, t1)
				w.wal(2, 21, 30, t1)
			},
			status: condIsTrue, reason: aretev1alpha1.ReasonProbeSucceeded,
			fragments: []string{"to 00000002000000000000001E", "(26 segments)"},
		},
		{
			name: "the old primary's last segment was lost in a failover",
			change: func(w walgRepo) {
				w.remove(seg(segName(1, 20)))
				w.history(2, t1)
				w.wal(2, 21, 30, t1)
			},
			status: condIsFalse, reason: aretev1alpha1.ReasonWALSegmentsMissing,
			fragments: []string{"WAL segment 000000010000000000000014 is missing", "although 000000020000000000000015 is archived"},
		},
		{
			name: "a gap on the new timeline is not hidden by the old one",
			change: func(w walgRepo) {
				w.history(2, t1)
				w.wal(2, 15, 16, t1) // the old primary went on to segment 20
				w.wal(2, 18, 30, t1)
			},
			status: condIsFalse, reason: aretev1alpha1.ReasonWALSegmentsMissing,
			fragments: []string{"WAL segment 000000020000000000000011 is missing"},
		},
		{
			name: "an old primary that archived on is ignored",
			change: func(w walgRepo) {
				w.partial(1, 15, t1)
				w.history(2, t1)
				w.wal(2, 15, 18, t1)
				w.wal(1, 40, 41, t1)
			},
			status: condIsTrue, reason: aretev1alpha1.ReasonProbeSucceeded, fragments: []string{"to 000000020000000000000012"},
		},
		{
			name: "promoted, nothing archived on the new timeline yet", change: func(w walgRepo) { w.history(2, t1) },
			status: condIsTrue, reason: aretev1alpha1.ReasonProbeSucceeded, fragments: []string{"to 000000010000000000000014"},
		},
		{
			name: "several switches",
			change: func(w walgRepo) {
				w.history(2, t1)
				w.wal(2, 21, 23, t1)
				w.history(3, t1) // switched again before a segment was full
				w.history(4, t1)
				w.wal(4, 24, 26, t1)
			},
			status: condIsTrue, reason: aretev1alpha1.ReasonProbeSucceeded, fragments: []string{"to 00000004000000000000001A"},
		},
		{
			name: "a history file is missing", change: func(w walgRepo) { w.wal(2, 21, 30, t1) },
			status: condIsFalse, reason: aretev1alpha1.ReasonWALSegmentsMissing,
			fragments: []string{"timeline history file 00000002.history is missing", "ends on timeline 00000001"},
		},
		{
			// The database was restored to a point before the newest backup.
			name:   "the newest timeline does not contain the backup",
			change: func(w walgRepo) { w.history(2, t1); w.wal(2, 3, 9, t1) },
			status: condIsFalse, reason: aretev1alpha1.ReasonWALSegmentsMissing,
			fragments: []string{"timeline 00000002 begins at segment 000000020000000000000003", "not part of its history"},
		},
		{
			name: "WAL of a timeline before the backup's is ignored",
			change: func(w walgRepo) {
				w.backup(3, 30, 31, t1, "")
				w.wal(3, 30, 33, t1)
				w.wal(1, 50, 60, t1)
				w.history(2, t0)
				w.history(3, t0)
			},
			status: condIsTrue, reason: aretev1alpha1.ReasonProbeSucceeded, fragments: []string{"base_00000003", "(4 segments)"},
		},

		// Not finding out is not the same as finding something.
		{
			name:   "WAL cannot be listed",
			change: func(w walgRepo) { w.listErr[walgPrefix+"/wal_005/"] = "AccessDenied" },
			status: condIsUnknown, reason: aretev1alpha1.ReasonBackupStateUnreadable, fragments: []string{"wal_005"},
		},
		{
			name:   "files_metadata.json cannot be read",
			change: func(w walgRepo) { w.getErr[backupDir+"/files_metadata.json"] = "AccessDenied" },
			status: condIsUnknown, reason: aretev1alpha1.ReasonBackupStateUnreadable, fragments: []string{"files_metadata.json"},
		},
		{
			name:   "files_metadata.json is cut off",
			change: func(w walgRepo) { w.put(backupDir+"/files_metadata.json", `{"Files":{"a":{`, t0) },
			status: condIsUnknown, reason: aretev1alpha1.ReasonBackupStateUnreadable, fragments: []string{"files_metadata.json"},
		},
		{
			name: "no base backup", change: func(w walgRepo) { w.remove(walgPrefix + "/basebackups_005/") },
			status: condIsUnknown, reason: aretev1alpha1.ReasonRepositoryEmpty,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newWalgRepo(t)
			w.backup(1, 5, 7, t0, "")
			w.wal(1, 5, 20, t1)
			tc.change(w)
			got := w.check(t2)
			wantCheck(t, got, tc.status, tc.reason, tc.fragments...)
			if got.settled != (tc.status == condIsTrue) {
				t.Errorf("settled = %v for %s", got.settled, tc.status)
			}
		})
	}
}

// After a failover the former primary may go on archiving for a while, and its
// segments then lie next to those of the new timeline. A restore does not read
// them, so they must not stand in for segments missing at the beginning of the
// new timeline. Only a .partial file shows in the names where that is.
func TestWalgCheck_WhereATimelineBegins(t *testing.T) {
	cases := []struct {
		name     string
		archive  func(w walgRepo)
		status   metav1.ConditionStatus
		reason   string
		fragment string
	}{
		// Failovers that lost nothing.
		{
			name: "failover, the former primary is gone",
			archive: func(w walgRepo) {
				w.wal(1, 5, 15, t0)
				w.promote(2, 16, t1)
				w.wal(2, 16, 30, t1)
			},
			status: condIsTrue, reason: aretev1alpha1.ReasonProbeSucceeded, fragment: "to 00000002000000000000001E",
		},
		{
			name: "failover, the former primary completed its last segments",
			archive: func(w walgRepo) {
				w.wal(1, 5, 20, t0)
				w.promote(2, 16, t1)
				w.wal(2, 16, 30, t1)
			},
			status: condIsTrue, reason: aretev1alpha1.ReasonProbeSucceeded, fragment: "to 00000002000000000000001E",
		},
		{
			name: "failover exactly between two segments, which leaves no .partial",
			archive: func(w walgRepo) {
				w.wal(1, 5, 15, t0)
				w.history(2, t1)
				w.wal(2, 16, 30, t1)
			},
			status: condIsTrue, reason: aretev1alpha1.ReasonProbeSucceeded, fragment: "to 00000002000000000000001E",
		},
		{
			name: "two failovers",
			archive: func(w walgRepo) {
				w.wal(1, 5, 15, t0)
				w.promote(2, 16, t0)
				w.wal(2, 16, 22, t0)
				w.promote(3, 23, t1)
				w.wal(3, 23, 30, t1)
			},
			status: condIsTrue, reason: aretev1alpha1.ReasonProbeSucceeded, fragment: "to 00000003000000000000001E",
		},
		{
			name: "two failovers, both former primaries completed their last segments",
			archive: func(w walgRepo) {
				w.wal(1, 5, 18, t0)
				w.promote(2, 16, t0)
				w.wal(2, 16, 25, t0)
				w.promote(3, 23, t1)
				w.wal(3, 23, 30, t1)
			},
			status: condIsTrue, reason: aretev1alpha1.ReasonProbeSucceeded, fragment: "to 00000003000000000000001E",
		},
		{
			name: "two failovers within one segment",
			archive: func(w walgRepo) {
				w.wal(1, 5, 17, t0)
				w.promote(2, 16, t0)
				w.promote(3, 16, t1)
				w.wal(3, 16, 30, t1)
			},
			status: condIsTrue, reason: aretev1alpha1.ReasonProbeSucceeded, fragment: "to 00000003000000000000001E",
		},

		{
			// A segment or two of the former primary say nothing, and a database
			// nobody writes to archives nothing.
			name: "failover of an idle database, the former primary completed its last segments",
			archive: func(w walgRepo) {
				w.wal(1, 5, 15, t0)
				w.promote(2, 16, t1)
				w.wal(1, 16, 17, t1.Add(walgSettleTime-time.Minute))
			},
			status: condIsTrue, reason: aretev1alpha1.ReasonProbeSucceeded, fragment: "to 000000010000000000000011",
		},

		// The former primary is alive and archives on, and nothing of the new
		// timeline arrives. A restore follows the new timeline all the same.
		{
			name: "nothing of the new timeline is archived",
			archive: func(w walgRepo) {
				w.wal(1, 5, 15, t0)
				w.promote(2, 16, t1)
				w.wal(1, 16, 30, t1.Add(walgSettleTime))
			},
			status: condIsUnknown, reason: aretev1alpha1.ReasonTimelineStartUnknown,
			fragment: "timeline 00000002 has a history file but no WAL",
		},
		{
			name: "nothing of the new timeline is archived, promoted between two segments",
			archive: func(w walgRepo) {
				w.wal(1, 5, 15, t0)
				w.history(2, t1)
				w.wal(1, 16, 30, t1.Add(walgSettleTime))
			},
			status: condIsUnknown, reason: aretev1alpha1.ReasonTimelineStartUnknown,
			fragment: "timeline 00000002 has a history file but no WAL",
		},
		{
			name: "nothing of the third timeline is archived",
			archive: func(w walgRepo) {
				w.wal(1, 5, 15, t0)
				w.promote(2, 16, t0)
				w.wal(2, 16, 22, t0)
				w.promote(3, 23, t1)
				w.wal(2, 23, 30, t1.Add(walgSettleTime))
			},
			status: condIsUnknown, reason: aretev1alpha1.ReasonTimelineStartUnknown,
			fragment: "timeline 00000003 has a history file but no WAL",
		},

		// Segments missing at the beginning of a timeline.
		{
			// Timeline 2 begins in segment 16, which was lost.
			name: "hidden by the former primary",
			archive: func(w walgRepo) {
				w.wal(1, 5, 20, t0)
				w.history(2, t1)
				w.wal(2, 17, 30, t1)
			},
			status: condIsUnknown, reason: aretev1alpha1.ReasonTimelineStartUnknown, fragment: "where timeline 00000002 begins",
		},
		{
			name: "hidden by the former primary, which ended just before the first one present",
			archive: func(w walgRepo) {
				w.wal(1, 5, 16, t0)
				w.promote(2, 15, t1)
				w.wal(2, 17, 30, t1)
			},
			status: condIsUnknown, reason: aretev1alpha1.ReasonTimelineStartUnknown, fragment: "where timeline 00000002 begins",
		},
		{
			name: "hidden on a timeline that has been left as well",
			archive: func(w walgRepo) {
				w.wal(1, 5, 20, t0)
				w.promote(2, 16, t0)
				w.wal(2, 17, 22, t0)
				w.promote(3, 23, t1)
				w.wal(3, 23, 30, t1)
			},
			status: condIsUnknown, reason: aretev1alpha1.ReasonTimelineStartUnknown, fragment: "where timeline 00000002 begins",
		},
		{
			name: "not hidden",
			archive: func(w walgRepo) {
				w.wal(1, 5, 15, t0)
				w.promote(2, 16, t1)
				w.wal(2, 18, 30, t1)
			},
			status: condIsFalse, reason: aretev1alpha1.ReasonWALSegmentsMissing,
			fragment: "WAL segments 000000010000000000000010 to 000000010000000000000011 (2) are missing",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newWalgRepo(t)
			w.backup(1, 5, 7, t0, "")
			tc.archive(w)
			wantCheck(t, w.check(t2), tc.status, tc.reason, tc.fragment)
		})
	}

	t.Run("a base backup on the new timeline settles it", func(t *testing.T) {
		w := newWalgRepo(t)
		w.backup(1, 5, 7, t0, "")
		w.wal(1, 5, 20, t0)
		w.history(2, t1)
		w.wal(2, 17, 30, t1)
		got := w.check(t2)
		wantCheck(t, got, condIsUnknown, aretev1alpha1.ReasonTimelineStartUnknown, "The next base backup settles this")
		if got.settled {
			t.Error("the next probe has to look at it again")
		}
		w.backup(2, 28, 29, t2, "")
		wantCheck(t, w.check(t2), condIsTrue, aretev1alpha1.ReasonProbeSucceeded, "base_00000002000000000000001C")
	})
}

// A repository is written to while it is checked. None of this is a fault.
func TestWalgCheck_NoFalseAlarm(t *testing.T) {
	recent := t2.Add(-10 * time.Minute)
	settled := t2.Add(2 * time.Hour)

	t.Run("a base backup in progress", func(t *testing.T) {
		w := newWalgRepo(t)
		w.backup(1, 5, 7, t0, "")
		w.wal(1, 5, 20, t1)
		// Tar parts arrive first, the sentinel last.
		running := walgPrefix + "/basebackups_005/base_000000010000000000000014"
		w.put(running+"/tar_partitions/part_001.tar.br", "x", recent)
		got := w.check(t2)
		wantCheck(t, got, condIsTrue, aretev1alpha1.ReasonProbeSucceeded, "base_000000010000000000000005")
	})

	t.Run("a later segment overtook an earlier one", func(t *testing.T) {
		w := newWalgRepo(t)
		w.backup(1, 5, 7, t0, "")
		w.wal(1, 5, 20, t1)
		w.wal(1, 22, 23, recent) // 21 is still being uploaded
		got := w.check(t2)
		wantCheck(t, got, condIsTrue, aretev1alpha1.ReasonProbeSucceeded, "Still awaited: WAL segment 000000010000000000000015")
		if got.settled {
			t.Error("an unfinished upload has to be looked at again on the next probe")
		}
		// If it never arrives it is a gap like any other.
		wantCheck(t, w.check(settled), condIsFalse, aretev1alpha1.ReasonWALSegmentsMissing, "000000010000000000000015 is missing")
	})

	t.Run("a segment overtook the history file of its timeline", func(t *testing.T) {
		w := newWalgRepo(t)
		w.backup(1, 5, 7, t0, "")
		w.wal(1, 5, 20, t1)
		w.wal(2, 21, 21, recent)
		got := w.check(t2)
		wantCheck(t, got, condIsTrue, aretev1alpha1.ReasonProbeSucceeded, "Still awaited", "00000002.history")
		wantCheck(t, w.check(settled), condIsFalse, aretev1alpha1.ReasonWALSegmentsMissing, "00000002.history")
	})

	t.Run("the last segment of a new backup is not archived yet", func(t *testing.T) {
		w := newWalgRepo(t)
		w.wal(1, 5, 20, t1)
		w.backup(1, 20, 21, recent, "")
		// The only backup: nothing can be promised yet, but nothing is wrong.
		got := w.check(t2)
		wantCheck(t, got, condIsUnknown, aretev1alpha1.ReasonWALNotYetArchived, "WAL segment 000000010000000000000015 is missing")

		// With an older complete one the repository can be restored.
		w.backup(1, 5, 7, t0, "")
		got = w.check(t2)
		wantCheck(t, got, condIsTrue, aretev1alpha1.ReasonProbeSucceeded,
			"base_000000010000000000000005 has all its files", "base_000000010000000000000014 waits for its WAL")
		if got.settled {
			t.Error("the new backup has to be looked at again on the next probe")
		}

		// The older one may be half deleted by retention. That is no finding.
		w.remove(walgPrefix + "/basebackups_005/base_000000010000000000000005/tar_partitions/")
		wantCheck(t, w.check(t2), condIsUnknown, aretev1alpha1.ReasonWALNotYetArchived)

		// After an hour the backup really lacks its WAL.
		wantCheck(t, w.check(settled), condIsFalse, aretev1alpha1.ReasonWALSegmentsMissing,
			"000000010000000000000015 is missing", "cannot be restored")
	})

	t.Run("an idle database", func(t *testing.T) {
		w := newWalgRepo(t)
		w.backup(1, 5, 7, t0, "")
		w.wal(1, 5, 7, t0)
		wantCheck(t, w.check(t0.Add(30*24*time.Hour)), condIsTrue, aretev1alpha1.ReasonProbeSucceeded)
	})

	t.Run("a permanent backup whose later WAL was deleted", func(t *testing.T) {
		w := newWalgRepo(t)
		// wal-g delete keeps the WAL of the permanent backup itself, and the
		// WAL from the oldest regular backup on.
		w.backup(1, 5, 7, t0, `,"IsPermanent":true`)
		w.wal(1, 5, 7, t0)
		w.backup(1, 40, 41, t1, "")
		w.wal(1, 40, 50, t1)
		wantCheck(t, w.check(t2), condIsTrue, aretev1alpha1.ReasonProbeSucceeded, "base_000000010000000000000028")
	})

	t.Run("time stamps wal-g writes do not matter", func(t *testing.T) {
		w := newWalgRepo(t)
		w.backup(1, 5, 7, t0, `,"StartTime":"2031-01-01T00:00:00Z","FinishTime":"not a time"`)
		w.wal(1, 5, 20, t1)
		wantCheck(t, w.check(t2), condIsTrue, aretev1alpha1.ReasonProbeSucceeded)
	})
}

// Retention removes the backup under examination, because a newer one has
// just finished. What the check saw of the old one means nothing.
func TestWalgCheck_RetentionDeletesBetweenRequests(t *testing.T) {
	for _, moment := range []string{
		"/basebackups_005/base_000000010000000000000005/",                // before the parts are listed
		"/basebackups_005/base_000000010000000000000005/tar_partitions/", // between the two listings
		"/wal_005/", // before the WAL is listed
	} {
		t.Run(moment, func(t *testing.T) {
			w := newWalgRepo(t)
			w.backup(1, 5, 7, t0, "")
			w.wal(1, 5, 20, t1)
			done := false
			w.before = func(r *http.Request) {
				if done || r.URL.Query().Get("prefix") != walgPrefix+moment {
					return
				}
				done = true
				w.backup(1, 18, 19, t2, "")
				w.remove(walgPrefix + "/basebackups_005/base_000000010000000000000005")
				for n := uint64(5); n < 18; n++ {
					w.remove(walgPrefix + "/wal_005/" + segName(1, n))
				}
			}
			got := w.check(t2)
			if !done {
				t.Fatal("the moment under test never came")
			}
			wantCheck(t, got, condIsTrue, aretev1alpha1.ReasonProbeSucceeded, "base_000000010000000000000012")
			if got.backup != "base_000000010000000000000012" {
				t.Errorf("checked backup = %q", got.backup)
			}
		})
	}

	t.Run("the sentinel of the old backup is deleted first", func(t *testing.T) {
		w := newWalgRepo(t)
		w.backup(1, 5, 7, t0, "")
		w.wal(1, 5, 20, t1)
		w.before = func(r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "base_000000010000000000000005_backup_stop_sentinel.json") {
				w.backup(1, 18, 19, t2, "")
				w.remove(walgPrefix + "/basebackups_005/base_000000010000000000000005")
			}
		}
		wantCheck(t, w.check(t2), condIsTrue, aretev1alpha1.ReasonProbeSucceeded, "base_000000010000000000000012")
	})

	t.Run("a store that never stands still gives no verdict", func(t *testing.T) {
		w := newWalgRepo(t)
		n := uint64(5)
		w.before = func(r *http.Request) {
			if r.URL.Query().Get("prefix") == walgPrefix+"/basebackups_005/" {
				w.remove(walgPrefix + "/basebackups_005/")
				w.backup(1, n, n, t0.Add(time.Duration(n)*time.Minute), "")
				n++
			}
		}
		wantCheck(t, w.check(t2), condIsUnknown, aretev1alpha1.ReasonBackupStateUnreadable, "changed during every attempt")
	})
}

func TestWalgCheck_SegmentSize(t *testing.T) {
	build := func(t *testing.T, startLSN, finishLSN uint64, names ...string) walgRepo {
		w := newWalgRepo(t)
		name := w.backup(1, 0, 0, t0, "")
		dir := walgPrefix + "/basebackups_005/"
		first := "base_" + names[0]
		for _, f := range []string{
			"/tar_partitions/part_001.tar.br", "/tar_partitions/part_003.tar.br", "/tar_partitions/backup_label.tar.br",
			"/tar_partitions/pg_control.tar.br", "/metadata.json", "/files_metadata.json",
		} {
			w.put(dir+first+f, string(w.objects[dir+name+f].body), t0)
		}
		w.put(dir+first+"_backup_stop_sentinel.json", fmt.Sprintf(
			`{"Version":2,"CompressedSize":25,"LSN":%d,"FinishLSN":%d}`, startLSN, finishLSN), t0)
		if first != name {
			w.remove(dir + name)
		}
		for _, n := range names {
			w.put(walgPrefix+"/wal_005/"+n+".br", "x", t1)
		}
		return w
	}
	const mib = 1 << 20
	check := func(w walgRepo, configured string) walgCheck {
		spec := w.spec(walgPrefix, aretev1alpha1.BackupFormatWalg)
		if configured != "" {
			spec.S3.ExtraEnv = map[string]string{"WALG_PG_WAL_SIZE": configured}
		}
		return newWalgStore(w.client(w.t), spec).checkNewestBackup(context.Background(), t2)
	}

	t.Run("derived from the backup name", func(t *testing.T) {
		// 64 MiB segments: 0x3F is the last one of a block.
		w := build(t, 1<<32+62*64*mib+40, 1<<32+63*64*mib+40,
			"00000001000000010000003E", "00000001000000010000003F", "000000010000000200000000")
		wantCheck(t, check(w, ""), condIsTrue, aretev1alpha1.ReasonProbeSucceeded, "(3 segments)")
		wantCheck(t, check(w, "64"), condIsTrue, aretev1alpha1.ReasonProbeSucceeded, "(3 segments)")
		wantCheck(t, check(w, "32"), condIsUnknown, aretev1alpha1.ReasonBackupStateUnreadable, "WALG_PG_WAL_SIZE")
		wantCheck(t, check(w, "sixty"), condIsUnknown, aretev1alpha1.ReasonBackupStateUnreadable, `WALG_PG_WAL_SIZE="sixty"`)
	})

	t.Run("a name that fits every size", func(t *testing.T) {
		// The backup starts in the first segment of a block and ends 80 MiB
		// later: two segments of 64 MiB, or six of 16 MiB.
		w := build(t, 1<<32+40, 1<<32+80*mib, "000000010000000100000000", "000000010000000100000001")
		wantCheck(t, check(w, ""), condIsUnknown, aretev1alpha1.ReasonBackupStateUnreadable, "ambiguous", "WALG_PG_WAL_SIZE")
		wantCheck(t, check(w, "64"), condIsTrue, aretev1alpha1.ReasonProbeSucceeded)
		wantCheck(t, check(w, "16"), condIsFalse, aretev1alpha1.ReasonWALSegmentsMissing, "(3) are missing")
	})

	t.Run("a start position on a segment boundary", func(t *testing.T) {
		// wal-g names the backup after the segment before it.
		w := build(t, 6*16*mib, 6*16*mib+40, "000000010000000000000005", "000000010000000000000006")
		w.remove(walgPrefix + "/wal_005/000000010000000000000005")
		wantCheck(t, check(w, ""), condIsTrue, aretev1alpha1.ReasonProbeSucceeded, "from 000000010000000000000006")
	})
}

// A repository can hold far more WAL than lies behind the newest backup.
func TestWalgCheck_ListsOnlyWhatIsBehindTheBackup(t *testing.T) {
	w := newWalgRepo(t)
	w.pageSize = 7
	w.wal(1, 0, 255, t0)
	w.backup(1, 230, 231, t1, "")
	wantCheck(t, w.check(t2), condIsTrue, aretev1alpha1.ReasonProbeSucceeded, "(26 segments)")
	if n := w.listedKeys[walgPrefix+"/wal_005/"]; n > 26+15 {
		t.Errorf("listed %d of 256 segments, expected at most 41", n)
	}
	if w.recursiveLists != 0 {
		t.Errorf("%d listings walked a whole prefix", w.recursiveLists)
	}
}

// minio-go ends a listing without an error when the context is cancelled
// between two pages. The rest of the repository must not look missing.
func TestWalgStore_CancelledListingIsAnError(t *testing.T) {
	w := newWalgRepo(t)
	w.pageSize = 5
	w.wal(1, 0, 50, t0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := newWalgStore(w.client(t), w.spec(walgPrefix, aretev1alpha1.BackupFormatWalg))

	seen := 0
	err := store.list(ctx, walgWALDir, "", func(string, minio.ObjectInfo) {
		if seen++; seen == 5 {
			cancel() // the first page is complete
		}
	})
	if err == nil {
		t.Fatalf("a listing cut short after %d of 51 objects was reported as complete", seen)
	}
}

func TestParseWalgTarParts(t *testing.T) {
	cases := []struct {
		name, in string
		want     []string
		fails    bool
	}{
		{"parts", `{"Files":{"a":{"x":[1,{"y":null}]}},"TarFileSets":{"p2":["a","b"],"p1":["c"]},"DatabasesByNames":{}}`,
			[]string{"p1", "p2"}, false},
		// Not uploaded: wal-g creates a tar only when it puts a file into it.
		{"no name, no files", `{"TarFileSets":{"":["x"],"p1":[],"p2":null,"p3":["a"]}}`, []string{"p3"}, false},
		{"no list", `{"Files":{}}`, nil, false},
		{"null", `{"TarFileSets":null}`, nil, false},
		{"cut off behind the list", `{"TarFileSets":{"p1":["a"]},"DatabasesByNames":{`, nil, true},
		{"cut off in the list", `{"TarFileSets":{"p1":["a"`, nil, true},
		{"not an object", `[]`, nil, true},
		{"empty", ``, nil, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseWalgTarParts(strings.NewReader(tc.in))
			if (err != nil) != tc.fails {
				t.Fatalf("err = %v", err)
			}
			if err == nil && !slices.Equal(got, tc.want) {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}
