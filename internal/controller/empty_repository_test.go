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
	"net/http"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	aretev1alpha1 "github.com/TobiasHofmaenner/arete/api/v1alpha1"
)

const (
	whenEmpty    = "whenEmpty"
	whenDegraded = "whenDegraded"

	reasonUnproven = aretev1alpha1.BRConditionalReasonRepositoryUnproven
	reasonNotNew   = aretev1alpha1.BRConditionalReasonRepositoryNotNew
)

// newRepository is a BackupRepository that was created a moment ago.
func newRepository(name string) *aretev1alpha1.BackupRepository {
	br := e2Only(name, time.Now())
	br.Status = aretev1alpha1.BackupRepositoryStatus{}
	return br
}

// startEmpty runs a new BackupRepository whose location holds nothing.
func startEmpty(t *testing.T, name string) *lifecycle {
	t.Helper()
	l := startLifecycle(t, newRepository(name))
	l.s3.deleteAll()
	return l
}

func (l *lifecycle) create(o client.Object) {
	l.t.Helper()
	if err := l.r.Create(context.Background(), o); err != nil {
		l.t.Fatal(err)
	}
}

// setStatus changes the stored status of the repository.
func (l *lifecycle) setStatus(change func(*aretev1alpha1.BackupRepository)) {
	l.t.Helper()
	br := l.get()
	change(br)
	if err := l.r.Status().Update(context.Background(), br); err != nil {
		l.t.Fatal(err)
	}
}

// conditional is a BackupRepositoryConditional for the repository of a
// lifecycle. Each of its variants creates a ConfigMap named after the object
// and the variant.
type conditional struct {
	*lifecycle
	r    *BackupRepositoryConditionalReconciler
	name string
}

// declare creates a BackupRepositoryConditional with the given age. change,
// if not nil, is applied to it first; it may also set a status.
func (l *lifecycle) declare(
	name string, age time.Duration, change func(*aretev1alpha1.BackupRepositoryConditional),
) *conditional {
	l.t.Helper()
	brc := &aretev1alpha1.BackupRepositoryConditional{}
	brc.Name, brc.Namespace, brc.UID, brc.Generation = name, jobTestNamespace, types.UID("uid of "+name), 1
	brc.CreationTimestamp = metav1.NewTime(time.Now().Add(-age))
	brc.Spec.RepositoryRef.Name = l.name
	brc.Spec.WhenHealthy = l.variant(name, slotHealthy)
	brc.Spec.WhenEmpty = l.variant(name, whenEmpty)
	brc.Spec.WhenDegraded = l.variant(name, whenDegraded)
	if change != nil {
		change(brc)
	}
	status := brc.Status
	l.create(brc)
	brc.Status = status
	if err := l.r.Status().Update(context.Background(), brc); err != nil {
		l.t.Fatal(err)
	}
	return &conditional{lifecycle: l, name: name,
		r: &BackupRepositoryConditionalReconciler{Client: l.r.Client, Scheme: l.r.Scheme}}
}

func (l *lifecycle) variant(name, slot string) *aretev1alpha1.VariantSpec {
	l.t.Helper()
	cm := &corev1.ConfigMap{Data: map[string]string{
		"m": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: " + name + "-" + slot + "\n",
	}}
	cm.Name, cm.Namespace = strings.ToLower("manifest-"+name+"-"+slot), jobTestNamespace
	l.create(cm)
	return &aretev1alpha1.VariantSpec{ManifestRef: aretev1alpha1.ManifestRef{
		ConfigMap: &aretev1alpha1.KeyedConfigMapReference{Name: cm.Name, Key: "m"},
	}}
}

// decide runs one reconcile and returns the object afterwards.
func (c *conditional) decide() *aretev1alpha1.BackupRepositoryConditional {
	c.t.Helper()
	if err := c.reconcileOnce(); err != nil {
		c.t.Fatal(err)
	}
	brc := &aretev1alpha1.BackupRepositoryConditional{}
	if err := c.lifecycle.r.Get(context.Background(), c.key(), brc); err != nil {
		c.t.Fatal(err)
	}
	return brc
}

func (c *conditional) reconcileOnce() error {
	_, err := c.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: c.key()})
	return err
}

func (c *conditional) key() client.ObjectKey {
	return client.ObjectKey{Namespace: jobTestNamespace, Name: c.name}
}

// applied returns the variants whose child exists.
func (c *conditional) applied() string {
	c.t.Helper()
	var found []string
	for _, slot := range []string{slotHealthy, whenEmpty, whenDegraded} {
		err := c.lifecycle.r.Get(context.Background(),
			client.ObjectKey{Namespace: jobTestNamespace, Name: c.name + "-" + slot}, &corev1.ConfigMap{})
		if err == nil {
			found = append(found, slot)
		} else if client.IgnoreNotFound(err) != nil {
			c.t.Fatal(err)
		}
	}
	return strings.Join(found, " ")
}

// wantDecision reconciles once and expects the given variant, and no other,
// to be applied. It returns the message of the decision.
func (c *conditional) wantDecision(slot string) string {
	c.t.Helper()
	brc := c.decide()
	cond := apimeta.FindStatusCondition(brc.Status.Conditions, aretev1alpha1.BRConditionalDecided)
	if got := c.applied(); brc.Status.Decided != slot || got != slot {
		c.t.Fatalf("decided %q and applied %q, want %q; condition: %+v", brc.Status.Decided, got, slot, cond)
	}
	wantCond(c.t, cond, metav1.ConditionTrue, aretev1alpha1.BRConditionalReasonOK)
	return cond.Message
}

// wantRefusal reconciles once and expects that nothing is applied, for the
// given reason, with a message that contains cause.
func (c *conditional) wantRefusal(reason, cause string) {
	c.t.Helper()
	brc := c.decide()
	cond := apimeta.FindStatusCondition(brc.Status.Conditions, aretev1alpha1.BRConditionalDecided)
	if got := c.applied(); got != "" {
		c.t.Fatalf("applied %q; condition: %+v", got, cond)
	}
	wantCond(c.t, cond, metav1.ConditionFalse, reason)
	if !strings.Contains(cond.Message, cause) {
		c.t.Errorf("message = %q, want it to contain %q", cond.Message, cause)
	}
	if brc.Status.ObservedRepositoryState == string(brStateEmpty) {
		c.t.Error("the status calls the repository empty without a proof")
	}
}

// A new repository starts without help: the first probe that is newer than
// the BackupRepositoryConditional is enough, whatever the store says about
// object versions.
func TestEmpty_NewRepositoryStarts(t *testing.T) {
	for name, tc := range map[string]struct {
		versions string // see fakeS3.versions
		note     string // what the message has to admit
	}{
		"versions are listed":           {"", ""},
		"no permission to list them":    {"AccessDenied", "s3:ListBucketVersions"},
		"the store does not offer it":   {"NotImplemented", "NotImplemented"},
		"the store ignores the request": {versionsIgnored, "does not list object versions"},
	} {
		t.Run(name, func(t *testing.T) {
			l := startEmpty(t, "new")
			l.s3.versions = tc.versions
			c := l.declare("db", time.Minute, func(brc *aretev1alpha1.BackupRepositoryConditional) {
				brc.Spec.WhenDegraded = nil
			})

			// Created seconds ago, not probed yet.
			if brc := c.decide(); brc.Status.Decided != "" || c.applied() != "" {
				t.Fatalf("decided %q before the first probe", brc.Status.Decided)
			}

			l.reconcile()
			message := c.wantDecision(whenEmpty)
			if checked := !strings.Contains(message, "not checked"); checked != (tc.note == "") ||
				!strings.Contains(message, tc.note) {
				t.Errorf("message = %q, want it to mention %q", message, tc.note)
			}
			c.wantDecision(whenEmpty) // and it stays that way
		})
	}
}

// The BackupRepositoryConditional is created after the repository was probed.
func TestEmpty_NewRepositoryStartsWithTheNextProbe(t *testing.T) {
	l := startEmpty(t, "new")
	l.reconcile()
	l.setStatus(func(br *aretev1alpha1.BackupRepository) {
		br.Status.ObservedInventory.ObservedAt = mtime(time.Now().Add(-2 * time.Second))
	})
	c := l.declare("db", 0, nil)
	c.wantRefusal(reasonUnproven, "before this object was created")

	l.reconcile()
	c.wantDecision(whenEmpty)
}

// The store is empty in all of these cases. What is missing is the proof.
func TestEmpty_NeedsACurrentStatus(t *testing.T) {
	inventory := func(br *aretev1alpha1.BackupRepository, taken time.Time) {
		br.Status.ObservedInventory.ObservedAt = mtime(taken)
	}
	for name, tc := range map[string]struct {
		change func(*aretev1alpha1.BackupRepository)
		cause  string
	}{
		"complete": {func(*aretev1alpha1.BackupRepository) {}, ""},
		"another location": {func(br *aretev1alpha1.BackupRepository) {
			br.Status.ObservedLocation = "restic:https://s3.example.com/backups/typo"
		}, "does not describe the location"},
		"written by a version without observedLocation": {func(br *aretev1alpha1.BackupRepository) {
			br.Status.ObservedLocation = ""
		}, "does not describe the location"},
		"written by a version without observedAt": {func(br *aretev1alpha1.BackupRepository) {
			br.Status.ObservedInventory.ObservedAt = nil
		}, "does not say when"},
		"another generation of the spec": {func(br *aretev1alpha1.BackupRepository) {
			br.Status.ObservedGeneration--
		}, "changed since its last probe"},
		"store not reachable": {func(br *aretev1alpha1.BackupRepository) {
			setCond(br, aretev1alpha1.ConditionReachable, condFalse(aretev1alpha1.ReasonS3Unreachable, "x"))
		}, "did not reach the store"},
		"not known whether it is reachable": {func(br *aretev1alpha1.BackupRepository) {
			setCond(br, aretev1alpha1.ConditionReachable, condUnknown(aretev1alpha1.ReasonLocationChanged, "x"))
		}, "did not reach the store"},
		"older than the conditional": {func(br *aretev1alpha1.BackupRepository) {
			inventory(br, time.Now().Add(-2*time.Minute))
		}, "before this object was created"},
		"too old": {func(br *aretev1alpha1.BackupRepository) {
			inventory(br, time.Now().Add(-31*time.Minute))
		}, "was last seen empty at"},
		"from the future": {func(br *aretev1alpha1.BackupRepository) {
			inventory(br, time.Now().Add(time.Hour))
		}, "was last seen empty at"},
	} {
		t.Run(name, func(t *testing.T) {
			l := startEmpty(t, "stale")
			l.reconcile()
			l.setStatus(tc.change)
			age := time.Minute
			if name == "too old" {
				age = 24 * time.Hour
			}
			c := l.declare("db", age, nil)
			if tc.cause == "" {
				c.wantDecision(whenEmpty) // otherwise the cases below prove nothing
				return
			}
			c.wantRefusal(reasonUnproven, tc.cause)

			// The next probe repairs every one of them.
			l.reconcile()
			c.wantDecision(whenEmpty)
		})
	}
}

// The status is a flawless proof in all of these cases, and wrong by now.
func TestEmpty_AsksTheStore(t *testing.T) {
	const prefix = "tenant/data"
	for name, tc := range map[string]struct {
		change        func(*lifecycle)
		reason, cause string
	}{
		"holds an object": {func(l *lifecycle) {
			l.s3.put(prefix+"/config", "x", time.Now())
		}, reasonUnproven, "holds objects under its prefix"},
		"holds an object, and versions are not listed": {func(l *lifecycle) {
			l.s3.put(prefix+"/config", "x", time.Now())
			l.s3.versions = "AccessDenied"
		}, reasonUnproven, "holds objects under its prefix"},
		"holds an object by the second request": {func(l *lifecycle) {
			l.s3.before = func(r *http.Request) {
				if r.URL.Query().Has("versions") {
					l.s3.put(prefix+"/config", "x", time.Now())
				}
			}
		}, reasonUnproven, "holds objects under its prefix"},
		"does not answer": {func(l *lifecycle) {
			l.s3.bucketErr = "Broken"
		}, reasonUnproven, "Broken"},
		"refuses the listing": {func(l *lifecycle) {
			l.s3.listErr[prefix+"/"] = "AccessDenied"
		}, reasonUnproven, aretev1alpha1.ReasonCredentialsRejected},
		"fails to list versions": {func(l *lifecycle) {
			l.s3.versions = "Broken"
		}, reasonUnproven, "could not be asked for deleted objects"},
		"credentials are gone": {func(l *lifecycle) {
			l.deleteCredentials()
		}, reasonUnproven, "credentials secret not found"},
		"backups were deleted": {func(l *lifecycle) {
			l.addRepository(prefix)
			l.s3.deleteVersioned(prefix)
		}, reasonNotNew, `versions of deleted objects under its prefix, for example of "config"`},
		"only a delete marker is left": {func(l *lifecycle) {
			l.s3.deleted = []fakeVersion{{key: prefix + "/config", marker: true, modified: time.Now()}}
		}, reasonNotNew, "versions of deleted objects"},
	} {
		t.Run(name, func(t *testing.T) {
			l := startEmpty(t, "look")
			l.reconcile()
			c := l.declare("db", time.Minute, nil)
			tc.change(l)
			c.wantRefusal(tc.reason, tc.cause)
		})
	}

	t.Run("deleted objects of a neighbour do not matter", func(t *testing.T) {
		l := startEmpty(t, "look")
		l.addRepository(prefix + "-old")
		l.s3.deleteVersioned(prefix + "-old")
		l.reconcile()
		l.declare("db", time.Minute, nil).wantDecision(whenEmpty)
	})
}

func (l *lifecycle) deleteCredentials() *corev1.Secret {
	l.t.Helper()
	ref := l.get().Spec.S3.CredentialsSecret
	secret := &corev1.Secret{}
	if err := l.r.Get(context.Background(), client.ObjectKey{Namespace: ref.Namespace, Name: ref.Name}, secret); err != nil {
		l.t.Fatal(err)
	}
	if err := l.r.Delete(context.Background(), secret); err != nil {
		l.t.Fatal(err)
	}
	secret.ResourceVersion = ""
	return secret
}

// validate probes the repository and gives it a good E2 result.
func (l *lifecycle) validate() {
	l.t.Helper()
	l.reconcile()
	l.deleteJobs()
	l.setStatus(func(br *aretev1alpha1.BackupRepository) {
		now := mtime(time.Now())
		br.Status.VerifiedLastValidationAt, br.Status.VerifiedLastSuccessfulValidationAt = now, now
		setCond(br, aretev1alpha1.ConditionMetadataValid, goodResult)
	})
	l.reconcile()
}

// wipe deletes the repository from a store that keeps nothing of deleted
// objects, and lets arete notice.
func (l *lifecycle) wipe() {
	l.t.Helper()
	l.s3.deleteAll()
	l.setStatus(func(br *aretev1alpha1.BackupRepository) { // the next inventory is due
		br.Status.ObservedInventory.ObservedAt = mtime(time.Now().Add(-10 * time.Hour))
	})
	if state := deriveBRState(l.reconcile()); state != brStateEmpty {
		l.t.Fatalf("state = %s: the test does not reach the state it is about", state)
	}
}

// The backups are deleted from a store that keeps nothing of them, so only
// arete knows that they existed.
func TestEmpty_RemembersABackup(t *testing.T) {
	// start returns a repository with a good backup and a conditional that
	// has seen it.
	start := func(t *testing.T, decided string) (*lifecycle, *conditional) {
		l := startLifecycle(t, newRepository("wiped"))
		c := l.declare("db", time.Minute, func(brc *aretev1alpha1.BackupRepositoryConditional) {
			brc.Status.Decided = decided
			brc.Spec.WhenDegraded, brc.Spec.WhenHealthy = nil, nil
		})
		l.reconcile()
		c.decide()
		return l, c
	}

	for _, decided := range []string{"", slotHealthy, whenEmpty, whenDegraded} {
		t.Run("decided before: "+decided, func(t *testing.T) {
			l, c := start(t, decided)
			l.wipe()
			c.wantRefusal(reasonNotNew, "held a finished backup")
			if got := c.decide().Status.Decided; got != decided {
				t.Errorf("decided = %q, want it unchanged", got)
			}

			// The way out that the message names.
			l.update(func(br *aretev1alpha1.BackupRepository) { br.Spec.S3.Prefix = "tenant/data-v2" })
			l.reconcile()
			c.wantDecision(whenEmpty)
		})
	}

	// BackupCurrent is Unknown for such a backup, but it exists.
	t.Run("the clock of the store was ahead", func(t *testing.T) {
		l := startLifecycle(t, newRepository("wiped"))
		l.s3.remove("tenant/data/snapshots/")
		l.s3.put("tenant/data/snapshots/bbb", "x", time.Now().Add(time.Hour))
		wantCond(t, find(l.reconcile(), aretev1alpha1.ConditionBackupCurrent),
			metav1.ConditionUnknown, aretev1alpha1.ReasonBackupTimeInFuture)
		c := l.declare("db", time.Minute, func(brc *aretev1alpha1.BackupRepositoryConditional) {
			brc.Spec.WhenDegraded = nil
		})
		c.decide()
		l.wipe()
		c.wantRefusal(reasonNotNew, "held a finished backup")
	})

	t.Run("decided by a version that did not record the location", func(t *testing.T) {
		l := startEmpty(t, "wiped")
		l.reconcile()
		c := l.declare("db", time.Minute, func(brc *aretev1alpha1.BackupRepositoryConditional) {
			brc.Status.Decided = slotHealthy
		})
		c.wantRefusal(reasonNotNew, "this object applied whenHealthy before")
	})

	t.Run("the conditional is new, but the BackupRepository knows a backup", func(t *testing.T) {
		l := startLifecycle(t, newRepository("wiped"))
		l.reconcile()
		l.setStatus(func(br *aretev1alpha1.BackupRepository) { // as E2 does
			br.Status.ClaimedLatestBackup = &aretev1alpha1.LatestBackupStatus{
				Name: "abc", CreatedAt: *mtime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)),
			}
		})
		l.wipe()
		l.declare("db", time.Minute, nil).wantRefusal(reasonNotNew, "2026-01-02T03:04:05Z")
	})
}

// startWalg runs a new BackupRepository of a wal-g repository, with a complete
// base backup from three hours ago.
func startWalg(t *testing.T, name string) (*lifecycle, walgRepo) {
	t.Helper()
	br := newRepository(name)
	br.Spec.Format, br.Spec.S3.Prefix = aretev1alpha1.BackupFormatWalg, walgPrefix
	l := startLifecycle(t, br)
	l.s3.deleteAll()
	w := walgRepo{l.s3, t}
	w.backup(1, 5, 7, time.Now().Add(-3*time.Hour), "")
	w.wal(1, 5, 20, time.Now().Add(-2*time.Hour))
	return l, w
}

// asOlderVersion turns the status into one of a version that recorded neither
// the location nor that it held a backup.
func (l *lifecycle) asOlderVersion(change func(*aretev1alpha1.BackupRepositoryStatus)) {
	l.t.Helper()
	l.setStatus(func(br *aretev1alpha1.BackupRepository) {
		br.Status.ObservedLocation, br.Status.ObservedBackupLocation = "", ""
		change(&br.Status)
	})
}

// The backups are gone without a trace in the store, and the conditional was
// created after that. Only the BackupRepository knows of them.
func TestEmpty_BackupRepositoryRemembers(t *testing.T) {
	keep := func(*aretev1alpha1.BackupRepositoryStatus) {}
	noClaims := func(st *aretev1alpha1.BackupRepositoryStatus) {
		st.ClaimedLastSuccessfulBackup, st.ClaimedLatestBackup = nil, nil
	}
	succeeded := mtime(time.Now().Add(-time.Hour))
	unreachable := func(l *lifecycle) {
		l.s3.bucketErr = "Broken"
		l.reconcile()
		l.s3.bucketErr = ""
	}
	start := map[aretev1alpha1.BackupFormat]func(*testing.T) *lifecycle{
		aretev1alpha1.BackupFormatRestic: func(t *testing.T) *lifecycle { return startLifecycle(t, newRepository("wiped")) },
		aretev1alpha1.BackupFormatWalg:   func(t *testing.T) *lifecycle { l, _ := startWalg(t, "wiped"); return l },
	}
	for name, tc := range map[string]struct {
		formats string
		learn   func(*lifecycle)
	}{
		"a backup was listed": {"restic walg", func(l *lifecycle) { l.reconcile() }},
		"versions are not listed": {"restic walg", func(l *lifecycle) {
			l.s3.versions = "AccessDenied"
			l.reconcile()
		}},
		"a backup was listed and could not be read": {"walg", func(l *lifecycle) {
			l.s3.getErr[walgPrefix+"/basebackups_005/base_"+segName(1, 5)+walgSentinelSuffix] = "AccessDenied"
			if br := l.reconcile(); br.Status.ClaimedLastSuccessfulBackup != nil {
				l.t.Fatal("the test does not reach the state it is about")
			}
		}},
		"a backup was listed before the store failed": {"restic", func(l *lifecycle) {
			l.s3.put("tenant/data/snapshots/bbb", "x", time.Now())
			l.s3.pageSize = 1
			l.s3.before = func(r *http.Request) {
				if strings.Contains(r.URL.Query().Get("continuation-token"), "/snapshots/") {
					l.s3.bucketErr = "Broken"
				}
			}
			if br := l.reconcile(); br.Status.ClaimedLastSuccessfulBackup != nil {
				l.t.Fatal("the test does not reach the state it is about")
			}
			l.s3.before, l.s3.bucketErr = nil, ""
			l.setStatus(func(br *aretev1alpha1.BackupRepository) { // so that wipe can change it
				br.Status.ObservedInventory = &aretev1alpha1.InventoryStatus{ObjectCount: 3}
			})
		}},
		// Made and deleted between two probes. The result arrives together with
		// the probe that finds the repository empty.
		"only a validator saw a backup": {"restic", func(l *lifecycle) {
			l.s3.remove("tenant/data/snapshots/")
			if br := l.reconcile(); br.Status.ObservedBackupLocation != "" {
				l.t.Fatal("the test does not reach the state it is about")
			}
			l.finish(labelLevelE2, 0, `[{"time":"2026-01-02T03:04:05Z","id":"abc","short_id":"abc"}]`)
		}},
		"claimed by an older version, store unreachable since": {"restic walg", func(l *lifecycle) {
			l.reconcile()
			l.asOlderVersion(keep)
			unreachable(l)
		}},
		"claimed by an older version, credentials missing since": {"restic walg", func(l *lifecycle) {
			l.reconcile()
			l.asOlderVersion(keep)
			secret := l.deleteCredentials()
			l.r.credsTransient.Store(client.ObjectKey{Name: l.name}, time.Now().Add(-10*time.Minute))
			l.reconcile()
			l.create(secret)
		}},
		"full retrieval with an older version": {"walg", func(l *lifecycle) {
			l.reconcile()
			l.asOlderVersion(func(st *aretev1alpha1.BackupRepositoryStatus) {
				noClaims(st)
				st.LastFullRetrieval = &aretev1alpha1.FullRetrievalStatus{
					CompletedAt: *succeeded, TriggerSource: aretev1alpha1.TriggerSourceManual,
				}
				setCondition(&st.Conditions, aretev1alpha1.ConditionFullRetrievalCompleted, goodResult)
			})
		}},
		"sampled retrieval with an older version": {"walg", func(l *lifecycle) {
			l.reconcile()
			l.asOlderVersion(func(st *aretev1alpha1.BackupRepositoryStatus) {
				noClaims(st)
				st.VerifiedLastSampledRetrievalAt = succeeded
				setCondition(&st.Conditions, aretev1alpha1.ConditionSampledIntegrityValid, goodResult)
			})
		}},
		"moved away and back": {"restic walg", func(l *lifecycle) {
			l.reconcile()
			for _, prefix := range []string{"tenant/unused", l.get().Spec.S3.Prefix} {
				l.s3.deleteAll()
				l.update(func(br *aretev1alpha1.BackupRepository) { br.Spec.S3.Prefix = prefix })
				l.reconcile()
			}
		}},
	} {
		for format := range strings.FieldsSeq(tc.formats) {
			t.Run(name+", "+format, func(t *testing.T) {
				l := start[aretev1alpha1.BackupFormat(format)](t)
				tc.learn(l)
				l.wipe()
				l.declare("db", time.Minute, nil).wantRefusal(reasonNotNew, "held a finished backup")

				// The way out that the message names.
				l.update(func(br *aretev1alpha1.BackupRepository) { br.Spec.S3.Prefix = "tenant/data-v2" })
				l.reconcile()
				l.declare("other", time.Minute, nil).wantDecision(whenEmpty)
			})
		}
	}
}

// The BackupRepositoryConditional looks at the repository only while the store
// does not answer. After that the BackupRepository is created again and knows
// nothing.
func TestEmpty_BackupSeenOnlyDuringAnOutage(t *testing.T) {
	l, _ := startWalg(t, "outage")
	l.reconcile()
	l.s3.bucketErr = "Broken"
	l.reconcile()
	c := l.declare("db", time.Minute, func(brc *aretev1alpha1.BackupRepositoryConditional) {
		brc.Spec.WhenDegraded = nil
	})
	c.decide()

	old := l.get()
	if err := l.r.Delete(context.Background(), old); err != nil {
		t.Fatal(err)
	}
	again := newRepository(l.name)
	again.Spec = old.Spec
	l.create(again)
	l.s3.bucketErr = ""
	l.s3.deleteAll()
	if br := l.reconcile(); br.Status.ObservedBackupLocation != "" || deriveBRState(br) != brStateEmpty {
		t.Fatal("the test does not reach the state it is about")
	}
	c.wantRefusal(reasonNotNew, "held a finished backup")
}

// None of this says that the repository held a backup.
func TestEmpty_NoSignOfABackup(t *testing.T) {
	// wal-g backup-list succeeds in a repository without a backup.
	t.Run("metadata validated while it was empty", func(t *testing.T) {
		l, _ := startWalg(t, "new")
		l.s3.deleteAll()
		l.reconcile()
		l.finish(labelLevelE2, 0, "No backups found")
		if br := l.reconcile(); br.Status.VerifiedLastSuccessfulValidationAt == nil {
			t.Fatal("the test does not reach the state it is about")
		}
		l.reconcile()
		l.declare("db", time.Minute, nil).wantDecision(whenEmpty)
	})

	t.Run("only WAL is archived, and then deleted", func(t *testing.T) {
		l, w := startWalg(t, "new")
		l.s3.deleteAll()
		w.wal(1, 1, 3, time.Now())
		l.reconcile()
		l.wipe()
		l.declare("db", time.Minute, nil).wantDecision(whenEmpty)
	})

	// The time of the old last backup stays in the status until then.
	t.Run("moved to a new location that is not reachable at first", func(t *testing.T) {
		l := startLifecycle(t, newRepository("new"))
		l.reconcile()
		l.s3.bucketErr = "Broken"
		l.update(func(br *aretev1alpha1.BackupRepository) { br.Spec.S3.Prefix = "tenant/data-v2" })
		for range 2 {
			if br := l.reconcile(); br.Status.ClaimedLastSuccessfulBackup == nil {
				t.Fatal("the test does not reach the state it is about")
			}
		}
		l.s3.bucketErr = ""
		l.reconcile()
		l.declare("db", time.Minute, nil).wantDecision(whenEmpty)
	})
}

// Some clients create folders as empty objects. They are not content, neither
// now nor as deleted versions.
func TestEmpty_FolderObjects(t *testing.T) {
	const prefix = "tenant/data"
	folders := func(l *lifecycle) {
		for _, dir := range []string{"/", "/data/", "/snapshots/"} {
			l.s3.put(prefix+dir, "", time.Now().Add(-time.Hour))
		}
	}
	t.Run("present", func(t *testing.T) {
		l := startEmpty(t, "folders")
		folders(l)
		if br := l.reconcile(); br.Status.ObservedInventory.ObjectCount != 0 || br.Status.ObservedBackupLocation != "" {
			t.Errorf("%d objects, backup seen in %q", br.Status.ObservedInventory.ObjectCount, br.Status.ObservedBackupLocation)
		}
		l.declare("db", time.Minute, nil).wantDecision(whenEmpty)
	})
	t.Run("deleted", func(t *testing.T) {
		l := startEmpty(t, "folders")
		folders(l)
		l.s3.deleteVersioned(prefix)
		l.reconcile()
		l.declare("db", time.Minute, nil).wantDecision(whenEmpty)
	})
	t.Run("in front of an object", func(t *testing.T) {
		l := startEmpty(t, "folders")
		l.reconcile()
		c := l.declare("db", time.Minute, nil)
		folders(l)
		l.s3.put(prefix+"/snapshots/aaa", "x", time.Now())
		c.wantRefusal(reasonUnproven, "holds objects under its prefix")
	})
	t.Run("in front of a deleted object", func(t *testing.T) {
		l := startEmpty(t, "folders")
		folders(l)
		l.s3.put(prefix+"/snapshots/aaa", "x", time.Now())
		l.s3.deleteVersioned(prefix)
		l.reconcile()
		l.declare("db", time.Minute, nil).wantRefusal(reasonNotNew, `for example of "snapshots/aaa"`)
	})
	t.Run("with content", func(t *testing.T) {
		l := startEmpty(t, "folders")
		l.s3.put(prefix+"/data/", "x", time.Now())
		if state := deriveBRState(l.reconcile()); state == brStateEmpty {
			t.Error("an object that holds something was left out")
		}
	})
}

// The clock of the API server was wrong when the conditional was created. No
// probe would be newer than that for a year.
func TestEmpty_ConditionalFromTheFuture(t *testing.T) {
	l := startEmpty(t, "clock")
	l.reconcile()
	l.declare("skewed", -2*time.Minute, nil).wantRefusal(reasonUnproven, "before this object was created")
	l.declare("db", -365*24*time.Hour, nil).wantDecision(whenEmpty)
}

// No first decision of any kind is made from a status that says nothing about
// the repository in the current spec.
func TestFirstDecision_NeedsACurrentStatus(t *testing.T) {
	move := func(l *lifecycle) {
		l.update(func(br *aretev1alpha1.BackupRepository) { br.Spec.S3.Prefix = "tenant/unused" })
	}
	touch := func(l *lifecycle) {
		l.update(func(br *aretev1alpha1.BackupRepository) { br.Spec.MaxBackupLag.Duration += time.Hour })
	}
	reject := func(l *lifecycle) {
		l.reconcile()
		l.finish(labelLevelE2, 1, "Fatal: repository contains errors")
		l.reconcile()
	}
	for name, tc := range map[string]struct {
		status func(*lifecycle) // what the last probe found
		change func(*lifecycle) // what happened since, nil: nothing
		cause  string           // of the refusal, "" if there is none
		then   string           // the decision after the next probe
	}{
		"healthy":                      {(*lifecycle).validate, nil, "", slotHealthy},
		"healthy at another location":  {(*lifecycle).validate, move, "does not describe the location", whenEmpty},
		"healthy before a change":      {(*lifecycle).validate, touch, "changed since its last probe", slotHealthy},
		"rejected":                     {reject, nil, "", whenDegraded},
		"rejected at another location": {reject, move, "does not describe the location", whenEmpty},
		"rejected before a change":     {reject, touch, "changed since its last probe", whenDegraded},
		"not probed yet":               {func(*lifecycle) {}, nil, "does not describe the location", whenDegraded},
	} {
		t.Run(name, func(t *testing.T) {
			l := startLifecycle(t, newRepository("first"))
			tc.status(l)
			if tc.change != nil {
				tc.change(l)
			}
			c := l.declare("db", time.Minute, nil)
			if tc.cause != "" {
				c.wantRefusal(reasonUnproven, tc.cause)
				l.reconcile()
			}
			c.wantDecision(tc.then)
		})
	}

	// It is not a first decision when the manifest was applied before. An edit
	// of the manifest does not wait for a probe.
	t.Run("decided before", func(t *testing.T) {
		l := startLifecycle(t, newRepository("first"))
		l.validate()
		touch(l)
		l.declare("db", time.Minute, func(brc *aretev1alpha1.BackupRepositoryConditional) {
			brc.Status.Decided = slotHealthy
		}).wantDecision(slotHealthy)
	})
}

// After a change of the location, the status keeps the time of the old last
// backup until the new location was read. That is not a backup at the new one.
func TestEmpty_ABackupElsewhereIsNotRemembered(t *testing.T) {
	l := startLifecycle(t, newRepository("moved"))
	l.reconcile()
	c := l.declare("db", time.Minute, nil)
	l.s3.bucketErr = "Broken"
	l.update(func(br *aretev1alpha1.BackupRepository) { br.Spec.S3.Prefix = "tenant/data-v2" })
	if br := l.reconcile(); br.Status.ClaimedLastSuccessfulBackup == nil {
		t.Fatal("the test does not reach the state it is about")
	}
	if got := c.decide().Status.ObservedBackupLocation; got != "" {
		t.Fatalf("observedBackupLocation = %q", got)
	}
}

// A repository is created with a wrong, empty prefix, which is then corrected.
func TestEmpty_CorrectedSpec(t *testing.T) {
	const right = "customer/with-backups"
	correct := func(br *aretev1alpha1.BackupRepository) { br.Spec.S3.Prefix = right }
	start := func(t *testing.T) (*lifecycle, *conditional) {
		l := startEmpty(t, "corrected")
		l.addRepository(right)
		l.reconcile()
		return l, l.declare("db", time.Minute, nil)
	}
	// In the end the backups are found and restored.
	restored := func(l *lifecycle, c *conditional) {
		l.t.Helper()
		l.validate()
		c.wantDecision(slotHealthy)
	}

	t.Run("before the decision", func(t *testing.T) {
		l, c := start(t)
		l.update(correct)
		c.wantRefusal(reasonUnproven, "does not describe the location")
		restored(l, c)
	})
	t.Run("during the decision", func(t *testing.T) {
		l, c := start(t)
		done := false
		l.s3.before = func(r *http.Request) {
			if r.URL.Query().Has("versions") && !done { // the last request before the child is created
				done = true
				l.update(correct)
			}
		}
		c.wantRefusal(reasonUnproven, `BackupRepository "corrected" changed during the decision`)
		restored(l, c)
	})
	t.Run("the conditional is changed during the decision", func(t *testing.T) {
		l, c := start(t)
		l.s3.before = func(*http.Request) {
			brc := &aretev1alpha1.BackupRepositoryConditional{}
			if err := l.r.Get(context.Background(), c.key(), brc); err != nil {
				t.Error(err)
				return
			}
			brc.Spec.RepositoryRef.Name = "another"
			brc.Generation++
			if err := l.r.Update(context.Background(), brc); err != nil {
				t.Error(err)
			}
		}
		c.wantRefusal(reasonUnproven, `BackupRepositoryConditional "db" changed during the decision`)
	})
}

// cached returns a client that answers reads of the object with the state it
// has now, as a cache does that lags behind.
func (l *lifecycle) cached(o client.Object, into func(client.Object) bool) client.Client {
	l.t.Helper()
	key := client.ObjectKeyFromObject(o)
	if err := l.r.Get(context.Background(), key, o); err != nil {
		l.t.Fatal(err)
	}
	old, err := runtime.DefaultUnstructuredConverter.ToUnstructured(o)
	if err != nil {
		l.t.Fatal(err)
	}
	return interceptor.NewClient(l.r.Client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if into(obj) && k == key {
				return runtime.DefaultUnstructuredConverter.FromUnstructured(old, obj)
			}
			return c.Get(ctx, k, obj, opts...)
		},
	})
}

func TestEmpty_RecreatedObjects(t *testing.T) {
	ctx := context.Background()

	t.Run("BackupRepository, seen only by the API server so far", func(t *testing.T) {
		l := startEmpty(t, "recreated")
		l.addRepository("customer/with-backups")
		l.reconcile()
		c := l.declare("db", time.Minute, nil)
		c.r.APIReader = l.r.Client
		c.r.Client = l.cached(l.get(), func(o client.Object) bool {
			_, ok := o.(*aretev1alpha1.BackupRepository)
			return ok
		})

		if err := l.r.Delete(ctx, l.get()); err != nil {
			t.Fatal(err)
		}
		again := newRepository("recreated")
		again.UID = "another" // and generation 1, like the old one
		again.Spec.S3.Endpoint, again.Spec.S3.Prefix = l.s3.srv.URL, "customer/with-backups"
		l.create(again)
		c.wantRefusal(reasonUnproven, "changed during the decision")
	})

	t.Run("BackupRepository, after the decision", func(t *testing.T) {
		l := startLifecycle(t, e2Only("recreated", time.Now().Add(-time.Hour)))
		l.reconcile()
		c := l.declare("db", time.Minute, nil)
		c.wantDecision(slotHealthy)

		old := l.get()
		if err := l.r.Delete(ctx, old); err != nil {
			t.Fatal(err)
		}
		again := &aretev1alpha1.BackupRepository{}
		again.Name, again.UID, again.Generation, again.Spec = old.Name, "another", 1, old.Spec
		again.CreationTimestamp = metav1.Now()
		l.create(again)
		c.wantDecision(slotHealthy) // not probed yet
		l.reconcile()
		c.wantDecision(slotHealthy) // no result yet
		l.finish(labelLevelE2, 1, "Fatal: repository contains errors")
		l.reconcile()
		if got := c.decide().Status.Decided; got != whenDegraded {
			t.Errorf("decided %q after a rejection, want %q", got, whenDegraded)
		}
	})

	t.Run("BackupRepository, deleted during the decision", func(t *testing.T) {
		l := startEmpty(t, "recreated")
		l.reconcile()
		c := l.declare("db", time.Minute, nil)
		br := l.get()
		l.s3.before = func(*http.Request) { _ = l.r.Delete(ctx, br) }
		c.wantRefusal(reasonUnproven, "could not be read again")
	})

	t.Run("BackupRepositoryConditional, deleted during the decision", func(t *testing.T) {
		l := startEmpty(t, "recreated")
		l.reconcile()
		c := l.declare("db", time.Minute, nil)
		l.s3.before = func(*http.Request) {
			brc := &aretev1alpha1.BackupRepositoryConditional{}
			brc.Name, brc.Namespace = c.key().Name, c.key().Namespace
			_ = l.r.Delete(ctx, brc)
		}
		if err := c.reconcileOnce(); err != nil {
			t.Fatal(err)
		}
		if got := c.applied(); got != "" {
			t.Fatalf("applied %q", got)
		}
	})

	t.Run("BackupRepositoryConditional, being deleted together with its child", func(t *testing.T) {
		l := startEmpty(t, "recreated")
		l.reconcile()
		c := l.declare("db", time.Minute, func(brc *aretev1alpha1.BackupRepositoryConditional) {
			brc.Finalizers = []string{metav1.FinalizerDeleteDependents}
		})
		brc := c.decide()
		for _, o := range []client.Object{
			brc, // stays until its child is gone
			&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: jobTestNamespace, Name: "db-" + whenEmpty}},
		} {
			if err := l.r.Delete(ctx, o); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.reconcileOnce(); err != nil {
			t.Fatal(err)
		}
		if got := c.applied(); got != "" {
			t.Fatalf("applied %q again", got)
		}
	})
}

// The namespace of a tenant is deleted and created again. The repository was
// seen empty once, and received its first backup after that.
func TestEmpty_RecreatedNamespace(t *testing.T) {
	l := startEmpty(t, "drill")
	l.reconcile()
	l.addRepository(l.get().Spec.S3.Prefix)
	secret := l.deleteCredentials()
	l.r.credsTransient.Store(client.ObjectKey{Name: l.name}, time.Now().Add(-10*time.Minute))
	br := l.reconcile()
	if deriveBRState(br) != brStateEmpty {
		t.Fatalf("state = %s: the test does not reach the state it is about", deriveBRState(br))
	}

	c := l.declare("db", 0, nil)
	c.wantRefusal(reasonUnproven, "did not reach the store")
	l.create(secret)
	c.wantRefusal(reasonUnproven, "did not reach the store")
	l.validate()
	c.wantDecision(slotHealthy)
}

// Two conditionals use one repository. The first has initialised its database,
// which has written its first object. The status still says empty.
func TestEmpty_TwoConditionals(t *testing.T) {
	l := startEmpty(t, "shared")
	l.reconcile()
	first, second := l.declare("first", time.Minute, nil), l.declare("second", time.Minute, nil)
	first.wantDecision(whenEmpty)
	l.s3.put("tenant/data/config", "x", time.Now())
	second.wantRefusal(reasonUnproven, "holds objects under its prefix")

	// The first keeps its decision, and does not create its child again.
	child := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: jobTestNamespace, Name: "first-" + whenEmpty}}
	if err := l.r.Delete(context.Background(), child); err != nil {
		t.Fatal(err)
	}
	brc := first.decide()
	cond := apimeta.FindStatusCondition(brc.Status.Conditions, aretev1alpha1.BRConditionalDecided)
	wantCond(t, cond, metav1.ConditionTrue, aretev1alpha1.BRConditionalReasonOK)
	if brc.Status.Decided != whenEmpty || !strings.Contains(cond.Message, "preserving prior decision") {
		t.Errorf("decided %q: %s", brc.Status.Decided, cond.Message)
	}
	if got := first.applied(); got != "" {
		t.Errorf("applied %q again", got)
	}
}

// A leader is lost between its decision and the record of it. The next one
// starts from the beginning.
func TestEmpty_LeaderChange(t *testing.T) {
	lost := errors.New("leader election lost")
	for name, funcs := range map[string]interceptor.Funcs{
		"before the child was created": {
			Apply: func(context.Context, client.WithWatch, runtime.ApplyConfiguration, ...client.ApplyOption) error {
				return lost
			},
		},
		"before the status was written": {
			SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch,
				...client.SubResourcePatchOption) error {
				return lost
			},
		},
	} {
		start := func(t *testing.T) (*lifecycle, *conditional) {
			l := startEmpty(t, "handover")
			l.reconcile()
			c := l.declare("db", time.Minute, nil)
			next := c.r
			c.r = &BackupRepositoryConditionalReconciler{Scheme: next.Scheme,
				Client: interceptor.NewClient(l.r.Client.(client.WithWatch), funcs)}
			_ = c.reconcileOnce()
			c.r = next
			return l, c
		}
		t.Run(name+", still empty", func(t *testing.T) {
			_, c := start(t)
			c.wantDecision(whenEmpty)
		})
		t.Run(name+", not empty any more", func(t *testing.T) {
			l, c := start(t)
			before := c.applied()
			l.s3.put("tenant/data/config", "x", time.Now())
			if brc := c.decide(); brc.Status.Decided != "" || c.applied() != before {
				t.Fatalf("decided %q, applied %q (before: %q)", brc.Status.Decided, c.applied(), before)
			}
		})
	}
}
