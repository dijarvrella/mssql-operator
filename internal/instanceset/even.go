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

// CountsEven is the one "even" rule of design 18 (6.2) for copies and for primaries: every
// counted member's count lies within [floor(mean), ceil(mean)] of the counts of those members
// (equivalently: the largest and smallest count differ by at most 1). The caller passes the serving
// members (Active, not Draining or Drained); members absent from counts hold 0.
func CountsEven(counts map[string]int, members []string) bool {
	if len(members) == 0 {
		return true
	}
	total := 0
	for _, m := range members {
		total += counts[m]
	}
	lo := total / len(members)
	hi := lo
	if total%len(members) != 0 {
		hi++
	}
	for _, m := range members {
		if c := counts[m]; c < lo || c > hi {
			return false
		}
	}
	return true
}
