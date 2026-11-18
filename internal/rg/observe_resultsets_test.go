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

package rg

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"

	mssql "github.com/microsoft/go-mssqldb"
)

// multiDriver is a database/sql driver with go-mssqldb's result-set semantics (mssql.go Rows):
// HasNextResultSet is true only after Next has read to the end of the current set and met the next
// set's columns; NextResultSet then moves to it. This is what made Observe fail on every real
// instance ("the pools result set is missing", harness run 44284994153).
type multiDriver struct {
	sets [][][]driver.Value
	// fail, when set, ends Next at the end of set failAfter with that error, as go-mssqldb does
	// when an error token follows in the batch.
	fail      error
	failAfter int
}

func (d multiDriver) Open(string) (driver.Conn, error) { return &multiConn{d: d}, nil }

type multiConn struct{ d multiDriver }

func (c *multiConn) Prepare(string) (driver.Stmt, error) { return &multiStmt{c}, nil }
func (c *multiConn) Close() error                        { return nil }
func (c *multiConn) Begin() (driver.Tx, error)           { return nil, io.EOF }

type multiStmt struct{ c *multiConn }

func (s *multiStmt) Close() error                               { return nil }
func (s *multiStmt) NumInput() int                              { return -1 }
func (s *multiStmt) Exec([]driver.Value) (driver.Result, error) { return nil, io.EOF }
func (s *multiStmt) Query([]driver.Value) (driver.Rows, error) {
	return &multiRows{sets: s.c.d.sets, fail: s.c.d.fail, failAfter: s.c.d.failAfter}, nil
}

type multiRows struct {
	sets      [][][]driver.Value
	set, row  int
	nextCols  bool
	fail      error
	failAfter int
}

func (r *multiRows) Columns() []string {
	if len(r.sets[r.set]) == 0 {
		return make([]string, 9)
	}
	return make([]string, len(r.sets[r.set][0]))
}
func (r *multiRows) Close() error { return nil }
func (r *multiRows) Next(dest []driver.Value) error {
	if r.nextCols {
		return io.EOF
	}
	if r.row < len(r.sets[r.set]) {
		copy(dest, r.sets[r.set][r.row])
		r.row++
		return nil
	}
	if r.fail != nil && r.set == r.failAfter {
		return r.fail
	}
	if r.set+1 < len(r.sets) {
		r.nextCols = true // the next set's columns were read
	}
	return io.EOF
}
func (r *multiRows) HasNextResultSet() bool { return r.nextCols }
func (r *multiRows) NextResultSet() error {
	if !r.nextCols {
		return io.EOF
	}
	r.nextCols = false
	r.set++
	r.row = 0
	return nil
}

var observeSets = [][][]driver.Value{
	{{int64(1), "dbo." + ClassifierName, int64(0), "", int64(8)}},                              // configuration
	{{"rgp_x", int64(0), int64(100), int64(30), int64(0), int64(100)}},                         // pools
	{{"oms_x", "rgp_x", int64(0), int64(25), int64(0)}},                                        // workload groups
	{{"rgp_x", int64(12), int64(3)}},                                                           // pool stats
	{{"oms_x", "rgp_x", int64(1), int64(2), int64(0), int64(0), int64(0), int64(0), int64(0)}}, // group stats
}

func init() {
	sql.Register("rg-multi-sets", multiDriver{sets: observeSets})
	sql.Register("rg-multi-sets-error", multiDriver{sets: observeSets, failAfter: 0,
		fail: mssql.Error{Number: 1222, Class: 16, Message: "Lock request time out period exceeded."}})
}

// Observe's result sets are read as go-mssqldb delivers them: the one-row configuration set must be
// drained before the pools set can be reached.
func TestScanObserveReadsEverySetWithMssqlSemantics(t *testing.T) {
	db, err := sql.Open("rg-multi-sets", "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	rows, err := db.QueryContext(context.Background(), ObserveSQL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	m, st, err := scanObserve(rows)
	if err != nil {
		t.Fatalf("scanObserve: %v", err)
	}
	if !m.Enabled || len(m.Pools) != 1 || len(m.Groups) != 1 || len(st.Pools) != 1 || len(st.Groups) != 1 {
		t.Fatalf("every set read: %+v %+v", m, st)
	}
}

// An error later in the batch (after the configuration set) comes back as that SQL error, with its
// number and class, not as "the pools result set is missing".
func TestScanObserveReturnsAnErrorInTheMiddleOfTheBatch(t *testing.T) {
	db, err := sql.Open("rg-multi-sets-error", "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	rows, err := db.QueryContext(context.Background(), ObserveSQL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	_, _, err = scanObserve(rows)
	var me mssql.Error
	if !errors.As(err, &me) || me.Number != 1222 || me.Class != 16 {
		t.Fatalf("the SQL error with its number and class: %v", err)
	}
	if got := sanitize(err).Error(); !strings.Contains(got, "sql error 1222") || !strings.Contains(got, "class 16") {
		t.Fatalf("the sanitized error keeps number and class: %q", got)
	}
}
