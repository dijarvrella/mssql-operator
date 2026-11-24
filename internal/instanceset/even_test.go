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

package instanceset

import "testing"

func TestCountsEven(t *testing.T) {
	ms := []string{"a", "b", "c", "d"}
	for _, c := range []struct {
		counts map[string]int
		want   bool
	}{
		{map[string]int{"a": 64, "b": 64, "c": 64, "d": 63}, true},
		{map[string]int{"a": 85, "b": 85, "c": 85}, false}, // d holds 0
		{map[string]int{"a": 2, "b": 2, "c": 1, "d": 1}, true},
		{map[string]int{"a": 3, "b": 1, "c": 2, "d": 2}, false},
		{map[string]int{}, true},
	} {
		if got := CountsEven(c.counts, ms); got != c.want {
			t.Fatalf("%v: %v, want %v", c.counts, got, c.want)
		}
	}
	if !CountsEven(nil, nil) {
		t.Fatalf("no members is even")
	}
}
