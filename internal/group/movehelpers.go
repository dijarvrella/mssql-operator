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
	corev1 "k8s.io/api/core/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/logins"
)

// ActiveLoginCredential returns the active slot's login name and password from the group's
// operator-only credential Secret (CredentialSecretName). Added for the SQLDatabaseMove login test
// (SQLOP-9); it reads the same keys the group controller writes and changes nothing. The password
// must never be logged or written to status.
func ActiveLoginCredential(g *sqlv1alpha1.SQLDatabaseGroup, s *corev1.Secret) (login, password string, ok bool) {
	active := string(s.Data[credActive])
	if active == "" {
		return "", "", false
	}
	pw := string(s.Data[active+"_PASSWORD"])
	if pw == "" {
		return "", "", false
	}
	return logins.SlotName(LoginBase(g), active), pw, true
}
