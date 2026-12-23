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
	"encoding/binary"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

// testSegmentSize keeps the files small. PostgreSQL allows 1 MiB to 1 GiB.
const testSegmentSize = 1 << 20

// walSegment returns the bytes of a WAL segment as PostgreSQL writes them on
// a little-endian machine: the long page header followed by data.
func walSegment(timeline uint32, address uint64) []byte {
	b := make([]byte, testSegmentSize)
	binary.LittleEndian.PutUint16(b[0:], 0xD113) // page magic of PostgreSQL 16
	binary.LittleEndian.PutUint16(b[2:], 0x0002) // long header
	binary.LittleEndian.PutUint32(b[4:], timeline)
	binary.LittleEndian.PutUint64(b[8:], address)
	binary.LittleEndian.PutUint32(b[16:], 17)         // rest of a record from the page before
	binary.LittleEndian.PutUint64(b[24:], 7300000000) // system identifier
	binary.LittleEndian.PutUint32(b[32:], testSegmentSize)
	binary.LittleEndian.PutUint32(b[36:], 8192)
	return b
}

// TestE3WalgScript runs the real script with a stand-in for wal-g that copies
// a prepared file, whatever that file holds, and reports success.
func TestE3WalgScript(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("no sh available")
	}
	const size = testSegmentSize
	segment := walgSegment{timeline: 2, high: 0xA, low: 0xB01}
	address := uint64(0xA)<<32 + 0xB01*size
	good := walSegment(2, address)
	change := func(edit func(b []byte)) []byte {
		b := slices.Clone(good)
		edit(b)
		return b
	}

	cases := []struct {
		name    string
		content []byte // nil: the segment cannot be fetched
		first   bool   // the segment is the lowest one of its timeline
		want    string // the last line of a failed run; "" when it must succeed
	}{
		{name: "a WAL segment", content: good},
		{name: "not fetched", want: "not fetched, wal-g says: Archive '000000020000000A00000B01' does not exist."},
		{name: "empty", content: []byte{}, want: "not fetched"},
		// What wal-g leaves behind when decryption or decompression fails.
		{name: "cut off", content: good[:size/2], want: "524288 bytes long instead of 1048576"},
		{name: "cut off in the header", content: good[:20], want: "only 20 bytes long"},
		{name: "too long", content: append(slices.Clone(good), 0), want: "1048577 bytes long instead of 1048576"},
		{name: "not WAL", content: change(func(b []byte) { copy(b, "PGDMP") }), want: "does not start with a WAL segment header"},
		{
			name: "everything right but the page magic", content: change(func(b []byte) { b[1] = 0x12 }),
			want: "does not start with a WAL segment header",
		},
		{name: "zeros", content: make([]byte, size), want: "does not start with a WAL segment header"},
		{
			name: "a page from the middle of a segment", content: change(func(b []byte) { b[2] = 0 }),
			want: "does not start with a WAL segment header",
		},
		{
			name: "the next segment", content: walSegment(2, address+size),
			want: "holds WAL position A/B0200000, which belongs to another segment",
		},
		{
			name: "the same position 4 GiB later", content: walSegment(2, address+1<<32),
			want: "which belongs to another segment",
		},
		{name: "another timeline", content: walSegment(1, address), want: "belongs to timeline 00000001"},
		{name: "first segment of a timeline, begun on the old one", content: walSegment(1, address), first: true},
		{
			name: "first segment, but from a later timeline", content: walSegment(3, address), first: true,
			want: "belongs to timeline 00000003",
		},
	}
	stub := `#!/bin/sh
[ "$1" = wal-fetch ] || exit 9
[ "$WALG_DOWNLOAD_CONCURRENCY" = 1 ] || exit 9
echo "$2" >> "$STORE/calls"
[ -e "$STORE/$2.fail-once" ] && { rm "$STORE/$2.fail-once"; head -c 100 "$STORE/$2" > "$3"; exit 1; }
[ -e "$STORE/$2" ] || { echo "ERROR: something"; echo "Archive '$2' does not exist." >&2; exit 74; }
cat "$STORE/$2" > "$3"
`
	run := func(t *testing.T, store string, samples []walgSample) (string, error) {
		t.Helper()
		work, bin := t.TempDir(), t.TempDir()
		if err := os.WriteFile(filepath.Join(bin, "wal-g"), []byte(stub), 0o755); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(sh, "-c", e3WalgScript(samples, work))
		cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "STORE="+store)
		out, err := cmd.CombinedOutput()
		if _, statErr := os.Stat(filepath.Join(work, "seg")); !os.IsNotExist(statErr) {
			t.Error("the last segment was left in the work directory")
		}
		return string(out), err
	}

	other := walgSegment{timeline: 2, high: 0xA, low: 0xB05}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := t.TempDir()
			// The segment under test comes second: the script must go on after
			// a good one.
			writeSegment(t, store, "0000000200000009000000FF", walSegment(2, 9<<32+0xFF*size))
			if tc.content != nil {
				writeSegment(t, store, segment.String(), tc.content)
			}
			out, err := run(t, store, []walgSample{
				{walgSegment: walgSegment{timeline: 2, high: 9, low: 0xFF}}, {walgSegment: segment, first: tc.first},
			})
			if tc.want == "" {
				if err != nil || lastLine(out) != "OK 2 WAL segments verified" {
					t.Fatalf("a good segment was refused: %v\n%s", err, out)
				}
				return
			}
			if err == nil {
				t.Fatalf("the script accepted it:\n%s", out)
			}
			// lastLine is what ends up in the condition.
			if got := lastLine(out); !strings.HasPrefix(got, "WAL segment "+segment.String()+": ") || !strings.Contains(got, tc.want) {
				t.Errorf("message = %q, want it to name the segment and %q", got, tc.want)
			}
		})
	}

	t.Run("a first attempt that fails half-way is repeated", func(t *testing.T) {
		store := t.TempDir()
		writeSegment(t, store, other.String(), walSegment(2, 0xA<<32+0xB05*size))
		writeSegment(t, store, other.String()+".fail-once", nil)
		if out, err := run(t, store, []walgSample{{walgSegment: other}}); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		if calls, _ := os.ReadFile(filepath.Join(store, "calls")); strings.Count(string(calls), "\n") != 2 {
			t.Errorf("wal-g was called for: %q, want two attempts", calls)
		}
	})

	t.Run("Kubernetes leaves the script alone", func(t *testing.T) {
		// "$$" in container arguments becomes "$".
		if strings.Contains(e3WalgScript([]walgSample{{walgSegment: other}}, "/tmp"), "$$") {
			t.Error("the script contains $$")
		}
	})
}

func writeSegment(t *testing.T, dir, name string, content []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), content, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestWalkRepository_SampleHoldsEachSegmentOnce(t *testing.T) {
	w := newWalgRepo(t)
	w.wal(1, 3, 5, t0)
	w.history(2, t0)
	w.wal(2, 5, 6, t0)
	for _, name := range []string{
		"000000010000000000000004.lz4", // a second copy of a segment
		"000000010000000000000004.json", "000000010000000000000008.json", "000000010000000000000008_delta.br",
		"000000010000000000000008.partial.br", "000000010000000000000003.00000028.backup.br",
	} {
		w.put(walgPrefix+"/wal_005/"+name, "x", t0)
	}
	spec := w.spec(walgPrefix, aretev1alpha1.BackupFormatWalg)
	spec.SampledRetrievalObjects = new(int32(100))
	l, err := walkRepository(context.Background(), w.client(t), spec)
	if err != nil {
		t.Fatal(err)
	}
	want := []walgSample{
		{walgSegment{1, 0, 3}, true}, {walgSegment{1, 0, 4}, false}, {walgSegment{1, 0, 5}, false},
		{walgSegment{2, 0, 5}, true}, {walgSegment{2, 0, 6}, false},
	}
	if !slices.Equal(l.walSample, want) {
		t.Errorf("samples = %v, want %v", l.walSample, want)
	}
}
