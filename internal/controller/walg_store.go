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
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

// Layout of a wal-g repository, relative to spec.s3.prefix. Everything read
// in this file is a name, a size or a plaintext JSON file, so none of it
// needs the encryption key.
const (
	walgBackupDir      = "basebackups_005/"
	walgWALDir         = "wal_005/"
	walgSentinelSuffix = "_backup_stop_sentinel.json"
	walgPartsDir       = "tar_partitions/"
)

// walgSettleTime is how long a missing WAL segment is put down to an upload
// that is still running. wal-g uploads several segments in parallel, so a
// later one can arrive first, and a backup taken from a standby is complete
// before its last segment is archived. The time counts from the upload of the
// next object that proves the segment should exist, on the store's clock.
const walgSettleTime = time.Hour

// walgSegment names one WAL segment the way PostgreSQL does: the timeline and
// the two halves of the segment number.
type walgSegment struct {
	timeline, high, low uint32
}

func (s walgSegment) String() string {
	return fmt.Sprintf("%08X%08X%08X", s.timeline, s.high, s.low)
}

// number is the position of the segment in the WAL stream.
func (s walgSegment) number(size uint64) uint64 {
	return uint64(s.high)*segmentsPerHigh(size) + uint64(s.low)
}

func segmentsPerHigh(size uint64) uint64 { return (1 << 32) / size }

func walgSegmentAt(timeline uint32, number, size uint64) walgSegment {
	per := segmentsPerHigh(size)
	// Both halves fit: a position has 64 bits, and per segments cover 32 of them.
	return walgSegment{timeline: timeline, high: uint32(number / per), low: uint32(number % per)} //nolint:gosec
}

// walgExtensions are the suffixes wal-fetch looks for. The empty one is a
// segment stored without compression.
var walgExtensions = []string{"", "br", "gz", "lz4", "lzma", "lzo", "zst"}

var (
	walgSegmentPattern = regexp.MustCompile(`^([0-9A-F]{8})([0-9A-F]{8})([0-9A-F]{8})(?:\.(\w+))?$`)
	walgHistoryPattern = regexp.MustCompile(`^([0-9A-F]{8})\.history(?:\.(\w+))?$`)
	walgBackupPattern  = regexp.MustCompile(`^base_([0-9A-F]{8})([0-9A-F]{8})([0-9A-F]{8})`)
)

// parseWalgSegment reads an object name in wal_005/. It accepts complete WAL
// segments only. Delta files (_delta), partial segments (.partial), backup
// labels (.backup), timeline history files (.history) and upload metadata
// (.json) live in the same directory and are not segments.
func parseWalgSegment(name string) (walgSegment, bool) {
	m := walgSegmentPattern.FindStringSubmatch(name)
	if m == nil || !slices.Contains(walgExtensions, m[4]) {
		return walgSegment{}, false
	}
	return walgSegmentFromHex(m[1:4]), true
}

// walgBackupStart returns the segment in which a base backup starts, which is
// part of its name.
func walgBackupStart(backup string) (walgSegment, bool) {
	m := walgBackupPattern.FindStringSubmatch(backup)
	if m == nil {
		return walgSegment{}, false
	}
	return walgSegmentFromHex(m[1:4]), true
}

func walgSegmentFromHex(parts []string) walgSegment {
	var n [3]uint32
	for i, p := range parts {
		v, _ := strconv.ParseUint(p, 16, 32) // the pattern admits only 8 hex digits
		n[i] = uint32(v)
	}
	return walgSegment{timeline: n[0], high: n[1], low: n[2]}
}

// walgStore reads one wal-g repository.
type walgStore struct {
	client *minio.Client
	bucket string
	prefix string // ends with "/"
	// segmentSizeMB is WALG_PG_WAL_SIZE from spec.s3.extraEnv, "" when unset.
	segmentSizeMB string
}

func newWalgStore(client *minio.Client, spec aretev1alpha1.BackupRepositorySpec) walgStore {
	return walgStore{
		client: client, bucket: spec.S3.Bucket, prefix: spec.S3.Prefix + "/",
		segmentSizeMB: spec.S3.ExtraEnv["WALG_PG_WAL_SIZE"],
	}
}

// list calls visit for every object directly in dir, in name order, with the
// name relative to dir. With after set it starts behind that name.
func (s walgStore) list(
	ctx context.Context, dir, after string, visit func(name string, obj minio.ObjectInfo),
) error {
	opts := minio.ListObjectsOptions{Prefix: s.prefix + dir}
	if after != "" {
		opts.StartAfter = opts.Prefix + after
	}
	for obj, err := range listObjects(ctx, s.client, s.bucket, opts) {
		if err != nil {
			return fmt.Errorf("list %s: %w", opts.Prefix, err)
		}
		visit(strings.TrimPrefix(obj.Key, opts.Prefix), obj)
	}
	return nil
}

// walgBackup is a finished base backup. wal-g uploads the sentinel last, so a
// backup that is still being written has none and does not appear here.
type walgBackup struct {
	name      string
	completed time.Time // when the store received the sentinel
}

// backups lists the finished base backups in the order of byAge, newest first.
// "Newest" is the sentinel uploaded last, which is what wal-g restores as
// LATEST. The exception is a sentinel dated in the future, which wal-g takes
// for LATEST and byAge puts last. Marking a backup permanent does not rewrite
// its sentinel and so does not reorder them.
func (s walgStore) backups(ctx context.Context) ([]walgBackup, error) {
	var found []walgBackup
	err := s.list(ctx, walgBackupDir, "", func(name string, obj minio.ObjectInfo) {
		if backup, ok := strings.CutSuffix(name, walgSentinelSuffix); ok {
			found = append(found, walgBackup{name: backup, completed: obj.LastModified})
		}
	})
	if err != nil {
		return nil, err
	}
	now := time.Now()
	slices.SortFunc(found, func(a, b walgBackup) int {
		return cmp.Or(byAge(a.completed, b.completed, now), cmp.Compare(b.name, a.name))
	})
	return found, nil
}

// sentinel reads the sentinel of a base backup into the given struct.
func (s walgStore) sentinel(ctx context.Context, backup string, into any) error {
	key := s.prefix + walgBackupDir + backup + walgSentinelSuffix
	body, err := getObjectBody(ctx, s.client, s.bucket, key)
	if err != nil {
		return fmt.Errorf("read sentinel %s: %w", key, err)
	}
	if err := json.Unmarshal(body, into); err != nil {
		return fmt.Errorf("parse sentinel %s: %w: %w", key, errMarkerDamaged, err)
	}
	return nil
}

// walgRestoreInfo is what the sentinel says about restoring the backup. The
// E1 probe does not parse these fields, so a sentinel that lacks them or
// writes them differently cannot hide the age of the backup.
type walgRestoreInfo struct {
	walgSentinel
	// LSN and FinishLSN are the backup's start and end in the WAL stream.
	LSN       *uint64 `json:"LSN"`
	FinishLSN uint64  `json:"FinishLSN"`
	// DeltaFrom is the backup that a delta backup builds on.
	DeltaFrom string `json:"DeltaFrom"`
	// FilesMetadataDisabled is set when files_metadata.json was left out.
	FilesMetadataDisabled bool `json:"FilesMetadataDisabled"`
}

// missingFiles checks that every file a restore of the backup reads exists,
// and returns a phrase for each one that does not. A delta backup is restored
// on top of the backups it builds on, so those are checked as well. files is
// the number of tar parts found.
func (s walgStore) missingFiles(
	ctx context.Context, backup string, info walgRestoreInfo,
) (missing []string, files int, err error) {
	seen := map[string]bool{}
	for {
		seen[backup] = true
		m, n, err := s.missingFilesOf(ctx, backup, info)
		if err != nil {
			return nil, 0, err
		}
		missing, files = append(missing, m...), files+n

		base := info.DeltaFrom
		if base == "" {
			return missing, files, nil
		}
		if seen[base] {
			return append(missing, "a full backup under the delta backups (they refer to each other)"), files, nil
		}
		info = walgRestoreInfo{}
		err = s.sentinel(ctx, base, &info)
		if s3ErrorCode(err) == minio.NoSuchKey {
			return append(missing, base+walgSentinelSuffix+", the base of delta backup "+backup), files, nil
		}
		if err != nil {
			return nil, 0, err
		}
		backup = base
	}
}

func (s walgStore) missingFilesOf(
	ctx context.Context, backup string, info walgRestoreInfo,
) (missing []string, files int, err error) {
	dir := walgBackupDir + backup + "/"
	sizes := map[string]int64{}
	var partBytes int64
	if err := s.list(ctx, dir, "", func(name string, obj minio.ObjectInfo) { sizes[name] = obj.Size }); err != nil {
		return nil, 0, err
	}
	if err := s.list(ctx, dir+walgPartsDir, "", func(name string, obj minio.ObjectInfo) {
		sizes[walgPartsDir+name] = obj.Size
		partBytes += obj.Size
		files++
	}); err != nil {
		return nil, 0, err
	}
	// An empty object is as useless as an absent one.
	require := func(name string) bool {
		if sizes[name] > 0 {
			return true
		}
		missing = append(missing, backup+"/"+name)
		return false
	}

	// Sentinels before version 2 carried the metadata themselves.
	var parts []string
	if info.Version >= 2 {
		require("metadata.json")
		if !info.FilesMetadataDisabled && require("files_metadata.json") {
			if parts, err = s.tarParts(ctx, dir+"files_metadata.json"); err != nil {
				return nil, 0, err
			}
		}
	}
	for _, p := range parts {
		require(walgPartsDir + p)
	}
	// pg_control travels in a part of its own that no list mentions.
	hasControl := false
	for name, size := range sizes {
		hasControl = hasControl || size > 0 && strings.HasPrefix(name, walgPartsDir+"pg_control.tar")
	}
	if !hasControl {
		missing = append(missing, backup+"/"+walgPartsDir+"pg_control.tar")
	}
	// Backups taken over the replication protocol, or without files metadata,
	// do not list their parts. The recorded size still gives a lower bound: it
	// is the sum of the tar parts, read before the last uploads had finished.
	if len(missing) == 0 && partBytes < info.CompressedSize {
		missing = append(missing, fmt.Sprintf("%s/%s: at least one part (%d bytes present, the sentinel records %d)",
			backup, walgPartsDir, partBytes, info.CompressedSize))
	}
	return missing, files, nil
}

// tarParts reads the names of the tar parts from files_metadata.json. The
// file also lists every file of the database cluster and can exceed a
// gigabyte, so it is read as a stream.
func (s walgStore) tarParts(ctx context.Context, name string) (parts []string, err error) {
	key := s.prefix + name
	if err := readObject(ctx, s.client, s.bucket, key, func(r io.Reader) (err error) {
		parts, err = parseWalgTarParts(r)
		return err
	}); err != nil {
		return nil, fmt.Errorf("read %s: %w", key, err)
	}
	return parts, nil
}

// parseWalgTarParts returns the keys of the TarFileSets object that hold at
// least one file, sorted. wal-g records an empty name when a backup has no
// label part. The document is read to its end: a restore parses all of it.
func parseWalgTarParts(r io.Reader) ([]string, error) {
	dec := json.NewDecoder(r)
	var parts []string
	err := eachJSONField(dec, func(field string) error {
		if field != "TarFileSets" {
			_, err := skipJSONValue(dec)
			return err
		}
		return eachJSONField(dec, func(part string) error {
			tokens, err := skipJSONValue(dec)
			if part != "" && tokens > len("[]") {
				parts = append(parts, part)
			}
			return err
		})
	})
	slices.Sort(parts)
	return parts, err
}

// eachJSONField reads an object, or null, and calls visit for every field.
// visit must read the field's value.
func eachJSONField(dec *json.Decoder, visit func(field string) error) error {
	open, err := dec.Token()
	if err != nil || open == nil {
		return err
	}
	if open != json.Delim('{') {
		return fmt.Errorf("found %v instead of an object", open)
	}
	for dec.More() {
		field, err := dec.Token()
		if err != nil {
			return err
		}
		if err := visit(field.(string)); err != nil { // the decoder admits only strings here
			return err
		}
	}
	_, err = dec.Token()
	return err
}

// skipJSONValue reads one value without keeping it and returns the number of
// its tokens.
func skipJSONValue(dec *json.Decoder) (tokens int, err error) {
	for depth := 0; ; {
		tok, err := dec.Token()
		if err != nil {
			return tokens, err
		}
		tokens++
		switch tok {
		case json.Delim('{'), json.Delim('['):
			depth++
		case json.Delim('}'), json.Delim(']'):
			depth--
		}
		if depth == 0 {
			return tokens, nil
		}
	}
}

// archivedSegment is a segment found in the store.
type archivedSegment struct {
	walgSegment
	at time.Time // when the store received it
}

// walgArchive is the part of wal_005/ from some segment on: the segments in
// name order, which is timeline first, and the timeline history files.
type walgArchive struct {
	segments  []archivedSegment
	histories map[uint32]time.Time
	// partials holds the segments archived with the suffix .partial. A standby
	// that is promoted in the middle of a segment leaves its unfinished copy on
	// the old timeline under this name, and the new timeline begins with the
	// same segment.
	partials map[walgSegment]bool
}

// archive lists wal_005/ from the given segment on. Later timelines sort
// behind it, so the listing holds everything a restore from there can read,
// and nothing older. A repository can hold many more segments than that.
func (s walgStore) archive(ctx context.Context, from walgSegment) (walgArchive, error) {
	out := walgArchive{histories: map[uint32]time.Time{}, partials: map[walgSegment]bool{}}
	// StartAfter excludes an exact match, which a segment stored without a
	// suffix would be. One digit less starts at most 15 segments early.
	first := from.String()
	err := s.list(ctx, walgWALDir, first[:len(first)-1], func(name string, obj minio.ObjectInfo) {
		if obj.Size == 0 || name < first {
			return
		}
		if seg, ok := parseWalgSegment(name); ok {
			out.segments = append(out.segments, archivedSegment{seg, obj.LastModified})
		} else if m := walgHistoryPattern.FindStringSubmatch(name); m != nil && slices.Contains(walgExtensions, m[2]) {
			timeline, _ := strconv.ParseUint(m[1], 16, 32)
			out.histories[uint32(timeline)] = obj.LastModified
		} else if seg, ok := parseWalgSegment(strings.Replace(name, ".partial", "", 1)); ok {
			out.partials[seg] = true
		}
	})
	return out, err
}

// newestSegment returns the last segment, by timeline and position, that is
// archived from the given one on, or nil if there is none.
func (s walgStore) newestSegment(ctx context.Context, from walgSegment) (*archivedSegment, error) {
	found, err := s.archive(ctx, from)
	if err != nil || len(found.segments) == 0 {
		return nil, err
	}
	return &found.segments[len(found.segments)-1], nil
}

// walgSpan is the WAL a base backup needs before it is consistent.
type walgSpan struct {
	timeline      uint32
	start, finish uint64    // positions in the WAL stream (LSN)
	completed     time.Time // when the backup finished
}

// walgContinuity is what an archive says about restoring one base backup.
type walgContinuity struct {
	broken      []string // evidence that a restore fails or stops early
	pending     []string // WAL the backup needs that may still be on its way
	late        []string // other files that may still be on their way
	unproven    string   // why the archive does not prove that a restore gets everything, "" if it does
	short       bool     // the archive ends before the end of the backup
	first, last walgSegment
	count       int // segments present from first to last
}

// continuity follows the segments that a restore of the backup to the latest
// state reads, and reports what is missing between them. It returns an error
// when the names do not fit the segment size.
//
// PostgreSQL recovers along the newest timeline it finds: it looks for the
// history file of the next timeline, and the next, until one is missing. It
// reads a segment from that timeline once the timeline has begun, and from
// its ancestors before that. Only the history file's content says where a
// timeline begins, and that is encrypted. The lowest segment present is taken
// instead, and any older timeline may supply a segment before it. This never
// invents a gap, but overlooks one that a former primary covered by archiving
// on after a failover. Where that is possible, the result is unproven (see
// unprovenStart).
//
// A former primary that archives on although nothing of the newest timeline
// arrives leaves the result unproven as well: a restore does not read what it
// archives. This counts only if one of its segments arrived much later than the
// history file. After an ordinary failover the former primary may complete a
// segment or two, and a database nobody writes to may archive nothing for days.
func (a walgArchive) continuity(span walgSpan, size uint64, now time.Time) (walgContinuity, error) {
	first := span.start / size
	finish := max(first, (max(span.finish, 1)-1)/size)
	out := walgContinuity{first: walgSegmentAt(span.timeline, first, size)}
	out.last = out.first
	settled := func(since time.Time) bool { return now.Sub(since) >= walgSettleTime }

	target := span.timeline
	for !a.histories[target+1].IsZero() {
		target++
	}
	const nowhere = 1 << 63 // no segment on it yet
	begin := uint64(0)
	if target > span.timeline {
		begin = nowhere
	}
	type numbered struct {
		archivedSegment
		n uint64
	}
	var all []numbered
	for _, seg := range a.segments {
		if uint64(seg.low) >= segmentsPerHigh(size) {
			return out, fmt.Errorf("segment %s does not fit a WAL segment size of %d MiB", seg.walgSegment, size>>20)
		}
		n := seg.number(size)
		all = append(all, numbered{seg, n})
		if seg.timeline == target {
			begin = min(begin, n)
		}
	}
	if missing, since := a.orphanTimeline(target); missing != 0 {
		text := fmt.Sprintf("timeline history file %08X.history is missing although files of that timeline or a later "+
			"one are archived; a restore to the latest state ends on timeline %08X without an error", missing, target)
		if settled(since) {
			out.broken = append(out.broken, text)
		} else {
			out.late = append(out.late, text)
		}
	}
	if target > span.timeline && begin < first {
		out.broken = append(out.broken, fmt.Sprintf("timeline %08X begins at segment %s, before this backup: "+
			"the backup is not part of its history, and a restore to the latest state fails",
			target, walgSegmentAt(target, begin, size)))
		return out, nil
	}

	readable := all[:0]
	for _, seg := range all {
		onPath := seg.timeline == target || seg.timeline >= span.timeline && seg.timeline < target && seg.n < begin
		if onPath && seg.n >= first {
			readable = append(readable, seg)
		}
	}
	slices.SortStableFunc(readable, func(x, y numbered) int { return cmp.Compare(x.n, y.n) })

	// gap reports that the segments from..to are missing. since is when the
	// object behind them arrived that shows they should be there.
	next, timeline := first, span.timeline
	gap := func(to uint64, since time.Time, behind string) {
		text := walgMissingRange(timeline, next, to, size)
		switch {
		case next <= finish && settled(since):
			out.broken = append(out.broken, fmt.Sprintf("%s; the backup needs the WAL from %s to %s and cannot be restored",
				text, out.first, walgSegmentAt(span.timeline, finish, size)))
		case next <= finish:
			out.pending = append(out.pending, text)
		case settled(since):
			out.broken = append(out.broken, fmt.Sprintf("%s although %s is archived; a restore to the latest state "+
				"ends before the gap without an error", text, behind))
		default:
			out.late = append(out.late, text)
		}
	}
	for _, seg := range readable {
		if seg.n < next {
			continue // the same segment again, on another timeline or with another suffix
		}
		if seg.n > next {
			gap(seg.n-1, seg.at, seg.String())
		}
		out.last, out.count = seg.walgSegment, out.count+1
		next, timeline = seg.n+1, seg.timeline
	}
	if next <= finish {
		gap(finish, span.completed, "")
		out.short = true
	}
	if timeline := a.unprovenStart(span.timeline, target, size); timeline != 0 {
		out.unproven = fmt.Sprintf("the names in the archive do not show where timeline %08X begins, because an older "+
			"timeline was archived beyond that point; WAL missing at its beginning would go unnoticed. "+
			"The next base backup settles this", timeline)
	}
	if begin == nowhere && slices.ContainsFunc(a.segments, func(seg archivedSegment) bool {
		return seg.timeline < target && seg.at.Sub(a.histories[target]) >= walgSettleTime
	}) {
		out.unproven = fmt.Sprintf("timeline %08X has a history file but no WAL, and an older timeline was still archived "+
			"an hour later; a restore to the latest state follows timeline %08X and does not read that WAL", target, target)
	}
	return out, nil
}

// unprovenStart returns the first timeline behind from, up to target, of which
// the names do not show where it begins, or 0.
//
// Normally the older timeline ends where the new one begins, and segments lost
// at the beginning leave a gap. A former primary that archives on after a
// promotion fills this gap with segments of the old timeline, which a restore
// cannot use. There are two signs that it did:
//   - It has a segment at or behind the lowest one of the new timeline. That is
//     harmless if the .partial file of the promotion shows that the new timeline
//     begins just there.
//   - It has completed a segment in which a standby was promoted (.partial), and
//     no newer timeline has that segment.
func (a walgArchive) unprovenStart(from, target uint32, size uint64) uint32 {
	lowest := map[uint32]uint64{}    // the lowest segment present of each timeline
	newest := map[uint64]uint32{}    // the newest timeline that has each segment
	for _, seg := range a.segments { // older timelines come first
		if seg.timeline > target {
			break
		}
		n := seg.number(size)
		if _, ok := lowest[seg.timeline]; !ok {
			lowest[seg.timeline] = n
		}
		newest[n] = seg.timeline
	}
	for timeline := from + 1; timeline <= target; timeline++ {
		begin, ok := lowest[timeline]
		if !ok {
			continue // nothing was archived on it
		}
		shown := false
		for old := from; old < timeline; old++ {
			shown = shown || a.partials[walgSegmentAt(old, begin, size)]
		}
		for _, old := range a.segments {
			if old.timeline >= timeline {
				break
			}
			n := old.number(size)
			if n >= begin && !shown || n < begin && a.partials[old.walgSegment] && newest[n] == old.timeline {
				return timeline
			}
		}
	}
	return 0
}

// orphanTimeline returns the timeline whose history file is missing if files
// of a timeline behind target exist, and since when they do. Otherwise 0.
func (a walgArchive) orphanTimeline(target uint32) (missing uint32, since time.Time) {
	for _, seg := range a.segments {
		if seg.timeline > target && (since.IsZero() || seg.at.Before(since)) {
			since = seg.at
		}
	}
	for timeline, at := range a.histories {
		if timeline > target && (since.IsZero() || at.Before(since)) {
			since = at
		}
	}
	if since.IsZero() {
		return 0, since
	}
	return target + 1, since
}

// walgMissingRange says that the segments from..to are missing.
func walgMissingRange(timeline uint32, from, to, size uint64) string {
	if from == to {
		return fmt.Sprintf("WAL segment %s is missing", walgSegmentAt(timeline, from, size))
	}
	return fmt.Sprintf("WAL segments %s to %s (%d) are missing",
		walgSegmentAt(timeline, from, size), walgSegmentAt(timeline, to, size), to-from+1)
}

// defaultSegmentSize is the WAL segment size of a PostgreSQL cluster created
// without --wal-segsize.
const defaultSegmentSize = 16 << 20

// segmentSizes returns the WAL segment sizes that explain the backup's name,
// the most likely one first. wal-g builds the name from the segment that
// holds the start position (or the byte before it). WALG_PG_WAL_SIZE decides
// if it is set, since wal-g itself needs it for any size but the default.
// Usually one size fits; a backup in the first segment of a 4 GiB block has
// the same name with every size.
func (s walgStore) segmentSizes(name walgSegment, start uint64) ([]uint64, error) {
	candidates := []uint64{defaultSegmentSize}
	for size := uint64(1 << 20); size <= 1<<30; size <<= 1 {
		if size != defaultSegmentSize {
			candidates = append(candidates, size)
		}
	}
	if s.segmentSizeMB != "" {
		mb, err := strconv.ParseUint(s.segmentSizeMB, 10, 32)
		if err != nil || !slices.Contains(candidates, mb<<20) {
			return nil, fmt.Errorf("WALG_PG_WAL_SIZE=%q in spec.s3.extraEnv is not a WAL segment size in MB", s.segmentSizeMB)
		}
		candidates = []uint64{mb << 20}
	}
	fits := slices.DeleteFunc(candidates, func(size uint64) bool {
		return name != walgSegmentAt(name.timeline, start/size, size) &&
			name != walgSegmentAt(name.timeline, (max(start, 1)-1)/size, size)
	})
	if len(fits) == 0 {
		return nil, fmt.Errorf("the backup name (segment %s) does not match its start position %X/%X "+
			"with the known WAL segment size; set WALG_PG_WAL_SIZE in spec.s3.extraEnv as the producer does",
			name, start>>32, start&0xFFFFFFFF)
	}
	return fits, nil
}
