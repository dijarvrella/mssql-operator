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
	"errors"
	"fmt"
	"testing"

	mssql "github.com/microsoft/go-mssqldb"
)

// Review 3 of #51: only "no file" is absence. A missing credential or bucket, a file being
// written or damaged must not read as absence (a retry would then take a second tail).
func TestAbsentIsOnlyNoFile(t *testing.T) {
	e3201 := func(msg string) error {
		return mssql.Error{Number: 3013, Message: "VERIFY DATABASE is terminating abnormally.",
			All: []mssql.Error{{Number: 3201, Message: msg}, {Number: 3013, Message: "VERIFY DATABASE is terminating abnormally."}}}
	}
	for _, tc := range []struct {
		name string
		err  error
		disk bool
		want bool
	}{
		{"disk: file not found", e3201("Cannot open backup device '/b/x_tail_1.trn'. Operating system error 2(The system cannot find the file specified.)."), true, true},
		{"disk: access denied", e3201("Cannot open backup device '/b/x_tail_1.trn'. Operating system error 5(Access is denied.)."), true, false},
		{"disk: path not found", e3201("Cannot open backup device '/b/x/y.trn'. Operating system error 3(The system cannot find the path specified.)."), true, false},
		{"disk: in use", e3201("Cannot open backup device '/b/x_tail_1.trn'. Operating system error 32(The process cannot access the file because it is being used by another process.)."), true, false},
		{"url: 404", e3201("Cannot open backup device 's3://h:9000/b/x_tail_1.trn'. Operating system error 50(The request is not supported.). HTTP status code 404."), false, true},
		{"url: NoSuchKey", e3201("Cannot open backup device 's3://h:9000/b/x_tail_1.trn'. Operating system error 2(NoSuchKey)."), false, true},
		{"url: no credential", e3201("Cannot open backup device 's3://h:9000/nobucket/x.trn'. Operating system error 50(The request is not supported.)."), false, false},
		{"url: 403", e3201("Cannot open backup device 's3://h:9000/b/x.trn'. HTTP status code 403 (Forbidden)."), false, false},
		// What SQL Server reported for a missing S3 object (move-s3, run 45461165266).
		{"url: missing object as reported", e3201("Cannot open backup device 's3://minio:9000/itest/move/x_tail_1.trn'. Operating system error 2(The system cannot find the file specified.)."), false, true},
		{"damaged file", e3201("The media family on device '/b/x.trn' is incorrectly formed."), true, false},
		{"not a server error", errors.New("connection failed"), true, false},
		{"wrapped", fmt.Errorf("verify: %w", e3201("Cannot open backup device '/b/x.trn'. Operating system error 2(The system cannot find the file specified.).")), true, true},
	} {
		if got := absent(tc.err, tc.disk); got != tc.want {
			t.Errorf("%s: absent = %v, want %v", tc.name, got, tc.want)
		}
	}
}
