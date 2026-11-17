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

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

const testSetName = "tier1"

const testDigest = "ghcr.io/squiderp/mssql-server-fts@sha256:c154470bef1d5cda091ac0eccb37cc50494a17e65d8d0127369f18ce42d6d9cb"

func newTestSet(ns string) *sqlv1alpha1.SQLInstanceSet {
	class := "csi-cinder-high-speed-gen2"
	res := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("31"),
		corev1.ResourceMemory: resource.MustParse("238Gi"),
	}
	maxdop := int32(2)
	ctp := int32(50)
	return &sqlv1alpha1.SQLInstanceSet{
		ObjectMeta: metav1.ObjectMeta{Name: "tier1", Namespace: ns},
		Spec: sqlv1alpha1.SQLInstanceSetSpec{
			AcceptEULA:          true,
			Image:               testDigest,
			ImagePullSecrets:    []corev1.LocalObjectReference{{Name: "ghcr-pull-secret"}},
			SAPasswordSecretRef: corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "sqlop-tier1-sa"}, Key: "password"},
			Members: []sqlv1alpha1.InstanceSetMember{
				{Name: "a", NodeSelector: map[string]string{"sqlop.squiderp.net/member": "a"}},
				{Name: "b", NodeSelector: map[string]string{"sqlop.squiderp.net/member": "b"}},
				{Name: "c", NodeSelector: map[string]string{"sqlop.squiderp.net/member": "c"}},
			},
			Tolerations: []corev1.Toleration{{Key: "workload", Operator: corev1.TolerationOpEqual, Value: "sqlop", Effect: corev1.TaintEffectNoSchedule}},
			Resources:   corev1.ResourceRequirements{Requests: res, Limits: res.DeepCopy()},
			Memory:      sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 237568, MaxServerMemoryMB: 221184},
			SQLConfig:   sqlv1alpha1.InstanceSQLConfig{MaxDegreeOfParallelism: &maxdop, CostThresholdForParallelism: &ctp},
			MSSQLConf:   map[string]string{"telemetry.customerfeedback": "false"},
			Storage:     sqlv1alpha1.InstanceStorageSpec{StorageClassName: &class, Size: resource.MustParse("3Ti")},
			BackupCredential: &sqlv1alpha1.BackupCredentialSpec{
				URL:       "s3://s3.us-east-va.io.cloud.ovh.us/squiderp-oms-attachments",
				SecretRef: corev1.LocalObjectReference{Name: "sql-backup-s3"},
			},
			Network: sqlv1alpha1.InstanceNetworkSpec{
				Clients: []sqlv1alpha1.NetworkClient{
					{Name: "tenants", NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"oms-tenant": "true"}}},
					{Name: "exporter",
						NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": "platform-data"}},
						PodSelector:       &metav1.LabelSelector{MatchLabels: map[string]string{"app.kubernetes.io/name": "mssql-exporter"}}},
				},
				BackupEgress: &sqlv1alpha1.BackupEgressSpec{
					CIDRs:     []string{"51.81.0.0/16"},
					Hostnames: []string{"s3.us-east-va.io.cloud.ovh.us"},
				},
			},
		},
	}
}

// fakeSQL records every batch per host and answers probes from a table.
type fakeSQL struct {
	mu        sync.Mutex
	batches   map[string][]string
	primaries map[string]int32
	down      map[string]bool
	failExec  string // substring: Exec fails for batches containing it
}

func newFakeSQL() *fakeSQL {
	return &fakeSQL{batches: map[string][]string{}, primaries: map[string]int32{}, down: map[string]bool{}}
}

func (f *fakeSQL) Probe(_ context.Context, t Target) (InstanceInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down[t.Host] {
		return InstanceInfo{}, errors.New("connection refused")
	}
	return InstanceInfo{Edition: "Enterprise Edition: Core-based Licensing (64-bit)", ProductVersion: "17.0.5005.3", Primaries: f.primaries[t.Host]}, nil
}

func (f *fakeSQL) Exec(_ context.Context, t Target, batch string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down[t.Host] {
		return errors.New("connection refused")
	}
	if f.failExec != "" && strings.Contains(batch, f.failExec) {
		return errors.New("injected failure")
	}
	f.batches[t.Host] = append(f.batches[t.Host], batch)
	return nil
}

func (f *fakeSQL) Certificate(_ context.Context, t Target, name string) (*CertificateInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down[t.Host] {
		return nil, errors.New("connection refused")
	}
	return &CertificateInfo{DER: []byte("der:" + t.Host + ":" + name), Thumbprint: "AB" + t.Host, NotAfter: time.Date(2027, 11, 17, 0, 0, 0, 0, time.UTC)}, nil
}

func (f *fakeSQL) all(host string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return strings.Join(f.batches[host], "\n--\n")
}

// fakeResolver answers from a table.
type fakeResolver map[string][]string

func (r fakeResolver) LookupIPAddr(_ context.Context, host string) ([]net.IPAddr, error) {
	ips, ok := r[host]
	if !ok {
		return nil, errors.New("no such host")
	}
	out := make([]net.IPAddr, 0, len(ips))
	for _, ip := range ips {
		out = append(out, net.IPAddr{IP: net.ParseIP(ip)})
	}
	return out, nil
}
