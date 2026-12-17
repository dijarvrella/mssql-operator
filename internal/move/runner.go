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

package move

import (
	"context"
	"sync"
	"time"
)

// Runner runs the long statements (RESTORE of a 67 GB full takes minutes) outside the reconcile,
// one job per key (move/member or move/source). The reconciler starts a job, returns, and reads
// the outcome on a later pass. Jobs live only in this process: after an operator restart the SQL
// side is read again (restore history, database state), which is the source of truth; a statement
// cut off by the restart left no restore-history row and is simply sent again.
type Runner struct {
	mu   sync.Mutex
	jobs map[string]*Job
	// Done is called (without the lock) when a job finishes, to requeue its move.
	Done func(key string)
}

// Job is one statement in flight or finished.
type Job struct {
	Desc     string
	Started  time.Time
	Finished time.Time
	Err      error
	Bytes    int64 // size of the backup being restored (for the restore rate)
	done     bool
	// reserved: a place held by Reserve for a statement about to start (counts as running).
	reserved bool
}

// Running reports whether a job is in flight.
func (j *Job) Running() bool { return !j.done }

// Start runs fn under key unless a job already exists for it; it returns false then.
func (r *Runner) Start(key, desc string, bytes int64, now time.Time, fn func(ctx context.Context) error) bool {
	r.mu.Lock()
	if r.jobs == nil {
		r.jobs = map[string]*Job{}
	}
	if old, ok := r.jobs[key]; ok && !old.reserved {
		r.mu.Unlock()
		return false
	}
	j := &Job{Desc: desc, Started: now, Bytes: bytes}
	r.jobs[key] = j
	r.mu.Unlock()
	go func() {
		err := fn(context.Background())
		r.mu.Lock()
		j.Err, j.done, j.Finished = err, true, time.Now()
		r.mu.Unlock()
		if r.Done != nil {
			r.Done(key)
		}
	}()
	return true
}

// Get returns a copy of the job under key.
func (r *Runner) Get(key string) (Job, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	j, ok := r.jobs[key]
	if !ok {
		return Job{}, false
	}
	return *j, true
}

// Take removes a finished job and returns it; a running job is left in place.
func (r *Runner) Take(key string) (Job, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	j, ok := r.jobs[key]
	if !ok || !j.done {
		return Job{}, false
	}
	delete(r.jobs, key)
	return *j, true
}

// Busy reports whether any job of the move (key prefix) is in flight.
func (r *Runner) Busy(prefix string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for k, j := range r.jobs {
		if len(k) >= len(prefix) && k[:len(prefix)] == prefix && !j.done {
			return true
		}
	}
	return false
}

// Count returns the number of jobs in flight whose key ends with suffix.
func (r *Runner) Count(suffix string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for k, j := range r.jobs {
		if !j.done && len(k) >= len(suffix) && k[len(k)-len(suffix):] == suffix {
			n++
		}
	}
	return n
}

// Reserve holds a place for the job key among the jobs in flight whose key ends with suffix, when
// fewer than n are (SQLOP-33: with several move workers, two passes that both counted 3 of 4
// restores on a member must not both start). The place counts as a running job until Start
// replaces it or Unreserve drops it. false: n are in flight (or key already runs).
func (r *Runner) Reserve(key, suffix string, n int) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.jobs[key]; ok {
		return false
	}
	c := 0
	for k, j := range r.jobs {
		if !j.done && len(k) >= len(suffix) && k[len(k)-len(suffix):] == suffix {
			c++
		}
	}
	if c >= n {
		return false
	}
	if r.jobs == nil {
		r.jobs = map[string]*Job{}
	}
	r.jobs[key] = &Job{reserved: true}
	return true
}

// Unreserve drops key's place if no statement was started on it.
func (r *Runner) Unreserve(key string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if j, ok := r.jobs[key]; ok && j.reserved {
		delete(r.jobs, key)
	}
}
