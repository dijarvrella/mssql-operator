/*
Copyright 2026.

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

package group

import (
	"context"
	"sync"
	"time"
)

// Long statements (the rejoin's COPY_ONLY tail BACKUP LOG and each RESTORE LOG) never run inside a
// reconcile (review item 1): a tracked background job per group runs them; the remedy records the
// job's ID, kind and start in status before it starts. A later reconcile re-attaches by ID; after
// an operator restart the ID is unknown and the job is declared lost, and its effect is read back
// from msdb (backup history on the primary, restore history on the member) before anything is
// sent again. The same pattern as internal/move (SQLOP-9, PR #25); kept here, to be unified later.

type jobState struct {
	done    bool
	err     error
	started time.Time
}

// jobRunner holds the jobs of this operator process (at most one per group: the ladder runs one
// rejoin at a time per group).
type jobRunner struct {
	mu   sync.Mutex
	jobs map[string]*jobState
}

func (j *jobRunner) start(id string, fn func() error) {
	j.mu.Lock()
	if j.jobs == nil {
		j.jobs = map[string]*jobState{}
	}
	js := &jobState{started: time.Now()}
	j.jobs[id] = js
	j.mu.Unlock()
	go func() {
		err := fn()
		j.mu.Lock()
		js.done, js.err = true, err
		j.mu.Unlock()
	}()
}

// get: known=false when this process does not have the job (operator restarted: lost).
func (j *jobRunner) get(id string) (known, done bool, err error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	js, ok := j.jobs[id]
	if !ok {
		return false, false, nil
	}
	return true, js.done, js.err
}

func (j *jobRunner) forget(id string) {
	j.mu.Lock()
	delete(j.jobs, id)
	j.mu.Unlock()
}

func (r *Reconciler) jobRunner() *jobRunner {
	r.jobsMu.Lock()
	defer r.jobsMu.Unlock()
	if r.jobs == nil {
		r.jobs = &jobRunner{}
	}
	return r.jobs
}

// startJob runs batch on member m in the background under bound (login bounded separately by
// LoginCap when the executor supports it). The caller has saved the job's ID in status first.
func (r *Reconciler) startJob(st *state, id, member, batch string, bound time.Duration) {
	if st.view.usedStale() {
		panic(staleViewAbort{}) // decided on a stale view: the pass runs again on fresh snapshots (decide)
	}
	t, ok := st.targets[member]
	exec := r.Exec
	cache := r.Snapshots
	r.jobRunner().start(id, func() error {
		if !ok {
			return errNoAddress(member)
		}
		ctx := context.Background()
		var err error
		if be, ok := exec.(BoundedExecutor); ok {
			err = be.ExecWithin(ctx, t, batch, bound)
		} else {
			ctx, cancel := context.WithTimeout(ctx, bound)
			err = exec.Exec(ctx, t, batch)
			cancel()
		}
		cache.Invalidate(t.Host)
		return err
	})
}

type errNoAddress string

func (e errNoAddress) Error() string { return "member " + string(e) + " has no address" }
