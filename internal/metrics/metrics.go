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

// Package metrics holds arete's custom Prometheus metrics. They register
// onto controller-runtime's shared registry at package init, so the
// controller's existing /metrics endpoint exposes them alongside the
// built-in reconcile/queue metrics.
//
// All metrics carry (br, format) labels so PromQL aggregations work
// per-tenant or per-format. DeleteRepository removes a repository's series
// when the BackupRepository is deleted.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

const (
	labelFormat = "format" // the backup format (restic, walg)
	labelLevel  = "level"  // the validation level (e2, e3, e4)
)

var (
	// ValidationRunsTotal counts completed E2/E3/E4 Jobs by outcome.
	// Labels: br, format, level (e2|e3|e4), result: success, failure (the
	// validator rejected the repository) or incomplete (it never started, or was
	// stopped before it gave an answer).
	ValidationRunsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "arete_validation_runs_total",
			Help: "Total completed E2/E3/E4 validation Jobs by outcome.",
		},
		[]string{"br", labelFormat, labelLevel, "result"},
	)

	// ValidationValidUntil is the time at which the last good result of a
	// level expires, as a Unix timestamp. Compare it with time(): once it has
	// passed, no validation succeeded within the level's interval plus its
	// allowance, whether or not arete is still reconciling the repository.
	// Absent for a level without a good result or without an interval.
	ValidationValidUntil = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "arete_validation_valid_until_timestamp_seconds",
			Help: "Unix time at which the last successful validation of a level expires.",
		},
		[]string{"br", labelFormat, labelLevel},
	)

	// ValidationDurationSeconds tracks Job wall-clock time. Buckets cover
	// E2 (~30s), E3 (~1m), and E4 (1s..30m+). Useful for SLO alerts on
	// Job latency degradation.
	ValidationDurationSeconds = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "arete_validation_duration_seconds",
			Help:    "Wall-clock duration of E2/E3/E4 validation Jobs.",
			Buckets: prometheus.ExponentialBuckets(1, 2, 12),
		},
		[]string{"br", labelFormat, labelLevel},
	)

	// E4ThroughputBPS mirrors status.lastFullRetrieval.throughputBytesPerSec.
	// Trending this catches network/disk degradation before a real DR.
	E4ThroughputBPS = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "arete_e4_throughput_bytes_per_sec",
			Help: "Bytes-per-second from the most recent E4 full retrieval.",
		},
		[]string{"br", labelFormat},
	)

	// E4BytesTransferred mirrors status.lastFullRetrieval.bytesTransferred.
	E4BytesTransferred = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "arete_e4_bytes_transferred",
			Help: "Bytes transferred in the most recent E4 full retrieval.",
		},
		[]string{"br", labelFormat},
	)

	// BackupAgeSeconds is now() - claimedLastSuccessfulBackup. Updated
	// every reconcile so freshness alerts work reliably.
	BackupAgeSeconds = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "arete_backup_age_seconds",
			Help: "Seconds since the most recent successful backup.",
		},
		[]string{"br", labelFormat},
	)

	// NewestWALSegmentAgeSeconds is now() - observedNewestWALSegment.archivedAt.
	// It bounds what a loss of the database would cost, but a high value alone
	// is not a fault: an idle database archives nothing.
	NewestWALSegmentAgeSeconds = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "arete_newest_wal_segment_age_seconds",
			Help: "Seconds since the newest WAL segment was archived. An idle database archives nothing, " +
				"so a high value alone is not a fault.",
		},
		[]string{"br", labelFormat},
	)

	// InventoryObjects mirrors observedInventory.objectCount.
	InventoryObjects = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "arete_inventory_objects",
			Help: "Total objects under the BackupRepository's S3 prefix.",
		},
		[]string{"br", labelFormat},
	)

	// InventoryBytes mirrors observedInventory.totalBytes. Trending this
	// catches runaway growth before it blows the cost budget.
	InventoryBytes = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "arete_inventory_bytes",
			Help: "Total bytes across all objects under the BackupRepository's S3 prefix.",
		},
		[]string{"br", labelFormat},
	)

	// InventoryTimestamp mirrors observedInventory.observedAt. It is a point
	// in time and not an age, so that time() - this keeps growing even if the
	// repository is no longer reconciled. It is always present: 0 means that
	// no complete listing is known, which must be visible, not absent.
	InventoryTimestamp = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "arete_inventory_timestamp_seconds",
			Help: "Unix time of the full listing behind arete_inventory_objects and arete_inventory_bytes; 0 if there is none.",
		},
		[]string{"br", labelFormat},
	)

	// ConditionState encodes each BackupRepository condition as a number:
	//   1  = True (healthy / passing)
	//   0  = False (broken — alert on this)
	//   -1 = Unknown (no current answer: never run, could not run, too old)
	// One time series per (br, format, condition). The full condition
	// taxonomy from the CRD is exposed.
	ConditionState = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "arete_condition_state",
			Help: "BackupRepository condition state: 1=True, 0=False, -1=Unknown.",
		},
		[]string{"br", labelFormat, "condition"},
	)

	// ValidationWaitingSince is the time at which a validation became due
	// that has not started yet, as a Unix timestamp. The series exists only
	// while the validation waits. A timestamp, unlike a duration, keeps
	// growing older when the controller itself stops.
	// Labels: br, format, level (e2|e3|e4), reason (LimitReached|
	// RepositoryBusy|ListingPending|StartFailed|CredentialsUnavailable|
	// S3Unreachable).
	ValidationWaitingSince = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "arete_validation_waiting_since_timestamp_seconds",
			Help: "Unix time since when a due E2/E3/E4 validation has been waiting to start. Absent when none waits.",
		},
		[]string{"br", labelFormat, labelLevel, "reason"},
	)
)

func init() {
	metrics.Registry.MustRegister(
		ValidationRunsTotal,
		ValidationValidUntil,
		ValidationDurationSeconds,
		E4ThroughputBPS,
		E4BytesTransferred,
		BackupAgeSeconds,
		NewestWALSegmentAgeSeconds,
		InventoryObjects,
		InventoryBytes,
		InventoryTimestamp,
		ConditionState,
		ValidationWaitingSince,
	)
}

// perRepository lists every metric labelled by BackupRepository name.
// Keep in step with the MustRegister call above.
var perRepository = []interface {
	DeletePartialMatch(prometheus.Labels) int
}{
	ValidationRunsTotal,
	ValidationValidUntil,
	ValidationDurationSeconds,
	E4ThroughputBPS,
	E4BytesTransferred,
	BackupAgeSeconds,
	NewestWALSegmentAgeSeconds,
	InventoryObjects,
	InventoryBytes,
	InventoryTimestamp,
	ConditionState,
	ValidationWaitingSince,
}

// DeleteRepository removes every series that belongs to the named
// BackupRepository. Call it when the object is deleted; otherwise its last
// values would be reported until the controller restarts.
func DeleteRepository(name string) {
	for _, m := range perRepository {
		m.DeletePartialMatch(prometheus.Labels{"br": name})
	}
}
