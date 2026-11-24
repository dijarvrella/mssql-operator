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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"sort"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// probeScript checks that SQL Server accepts TCP connections on 1433 inside the pod. It uses no
// credentials on purpose: a changed or disabled sa password, or slow logins under load, must not
// make members NotReady. It is an exec probe, so no network rule is needed. Real health (a login
// and a query) is the operator's TDS probe, which feeds the rollout health gate and status.
//
// There is no liveness and no startup probe: the kubelet must never restart SQL Server on its own. Restarts are
// decided by the operator (staged rollout, health gate, group coordinator) and, from SQLOP-6, by the
// fence agent. Liveness restarts on slow cold starts kept ~35 pods crash-looping on 2026-10-29.
const probeScript = `exec 3<>/dev/tcp/127.0.0.1/1433`

// fsGroup 10001 is the mssql group, needed to write the data volume.
const mssqlFSGroup int64 = 10001

// terminationGracePeriod gives SQL Server time for a clean shutdown (and, from SQLOP-6, the
// drain handshake in preStop).
const terminationGracePeriod int64 = 600

// MSSQLConf renders the set's default mssql.conf (spec.memory). The operator always sets
// hadr.hadrenabled and memory.memorylimitmb; validation refuses those keys in spec.mssqlConf.
func MSSQLConf(set *sqlv1alpha1.SQLInstanceSet) string {
	return renderMSSQLConf(set, set.Spec.Memory)
}

// MemberMSSQLConf renders one member's mssql.conf, with its effective memory.memorylimitmb.
func MemberMSSQLConf(set *sqlv1alpha1.SQLInstanceSet, member sqlv1alpha1.InstanceSetMember) string {
	return renderMSSQLConf(set, EffectiveMemory(set, member))
}

// ConfigMapKeyDefault holds the default mssql.conf in the set's ConfigMap.
const ConfigMapKeyDefault = "mssql.conf"

// MemberConfigMapKey holds one member's mssql.conf in the set's ConfigMap. It is written for every
// member at all times (members are permanent), so a pod that mounts it never finds it missing.
func MemberConfigMapKey(member string) string { return "mssql-" + member + ".conf" }

func renderMSSQLConf(set *sqlv1alpha1.SQLInstanceSet, mem sqlv1alpha1.InstanceMemorySpec) string {
	conf := map[string]string{}
	maps.Copy(conf, set.Spec.MSSQLConf)
	if _, ok := conf["telemetry.customerfeedback"]; !ok {
		// Design 12.5. Developer editions may ignore it; the egress policy blocks the traffic anyway.
		conf["telemetry.customerfeedback"] = "false"
	}
	conf["hadr.hadrenabled"] = "1"
	conf["memory.memorylimitmb"] = fmt.Sprintf("%d", mem.MemoryLimitMB)

	sections := map[string][]string{}
	var toplevel []string
	for k, v := range conf {
		section, key, ok := strings.Cut(k, ".")
		if !ok {
			toplevel = append(toplevel, fmt.Sprintf("%s = %s", k, v))
			continue
		}
		sections[section] = append(sections[section], fmt.Sprintf("%s = %s", key, v))
	}
	sort.Strings(toplevel)
	names := make([]string, 0, len(sections))
	for n := range sections {
		names = append(names, n)
	}
	sort.Strings(names)
	var b strings.Builder
	for _, l := range toplevel {
		b.WriteString(l + "\n")
	}
	for _, n := range names {
		entries := sections[n]
		sort.Strings(entries)
		fmt.Fprintf(&b, "[%s]\n", n)
		for _, e := range entries {
			b.WriteString(e + "\n")
		}
		b.WriteString("\n")
	}
	return b.String()
}

// hashOf returns a short stable hash of any JSON-encodable value.
func hashOf(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		// Only plain API structs are hashed; a marshal error is a programming error.
		panic(err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])[:16]
}

// BuildConfigMap renders the mssql.conf ConfigMap shared by all members: the default mssql.conf
// and one key per member with that member's effective mssql.conf. A member whose mssql.conf equals
// the default mounts the default key (so sets without overrides keep their pod template); a member
// with its own memory size mounts its own key.
func BuildConfigMap(set *sqlv1alpha1.SQLInstanceSet) *corev1.ConfigMap {
	data := map[string]string{ConfigMapKeyDefault: MSSQLConf(set)}
	for _, m := range set.Spec.Members {
		data[MemberConfigMapKey(m.Name)] = MemberMSSQLConf(set, m)
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      ConfigMapName(set),
			Namespace: set.Namespace,
			Labels:    SetLabels(set),
		},
		Data: data,
	}
}

// memberConfVolume is the mssql-conf volume of one member: the default key, or the member's own
// key when its mssql.conf differs from the default.
func memberConfVolume(set *sqlv1alpha1.SQLInstanceSet, member sqlv1alpha1.InstanceSetMember) corev1.VolumeSource {
	src := &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: ConfigMapName(set)}}
	if MemberMSSQLConf(set, member) != MSSQLConf(set) {
		src.Items = []corev1.KeyToPath{{Key: MemberConfigMapKey(member.Name), Path: ConfigMapKeyDefault}}
	}
	return corev1.VolumeSource{ConfigMap: src}
}

// BuildHeadlessService gives each member pod a stable DNS name for the endpoint URL.
func BuildHeadlessService(set *sqlv1alpha1.SQLInstanceSet) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      HeadlessServiceName(set),
			Namespace: set.Namespace,
			Labels:    SetLabels(set),
		},
		Spec: corev1.ServiceSpec{
			ClusterIP:                corev1.ClusterIPNone,
			PublishNotReadyAddresses: true,
			Selector:                 PodSelectorLabels(set),
			Ports: []corev1.ServicePort{
				{Name: "mssql", Port: SQLPort, TargetPort: intstr.FromInt32(SQLPort), Protocol: corev1.ProtocolTCP},
				{Name: "hadr", Port: EndpointPort(set), TargetPort: intstr.FromInt32(EndpointPort(set)), Protocol: corev1.ProtocolTCP},
			},
		},
	}
}

// BuildPDB blocks every eviction of a SQL pod; node maintenance goes through the operator's
// drain (docs/design/04-operations.md section 4.3).
func BuildPDB(set *sqlv1alpha1.SQLInstanceSet) *policyv1.PodDisruptionBudget {
	zero := intstr.FromInt32(0)
	return &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      PDBName(set),
			Namespace: set.Namespace,
			Labels:    SetLabels(set),
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MaxUnavailable: &zero,
			Selector:       &metav1.LabelSelector{MatchLabels: PodSelectorLabels(set)},
		},
	}
}

// mssqlPIDEnv returns the MSSQL_PID variable: the product key from a Secret when one is given,
// the edition name otherwise (EnterpriseCore by default).
func mssqlPIDEnv(set *sqlv1alpha1.SQLInstanceSet) corev1.EnvVar {
	if set.Spec.ProductKeySecretRef != nil {
		return corev1.EnvVar{Name: "MSSQL_PID", ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: *set.Spec.ProductKeySecretRef, Key: "productKey"},
		}}
	}
	return corev1.EnvVar{Name: "MSSQL_PID", Value: string(Edition(set))}
}

// Edition returns the set's edition with the default applied.
func Edition(set *sqlv1alpha1.SQLInstanceSet) sqlv1alpha1.SQLEdition {
	if set.Spec.Edition == "" {
		return sqlv1alpha1.EditionEnterpriseCore
	}
	return set.Spec.Edition
}

// SafeToEvictAnnotation stops the cluster autoscaler from removing a node that holds the pod
// (value SafeToEvictNever).
const (
	SafeToEvictAnnotation = "cluster-autoscaler.kubernetes.io/safe-to-evict"
	SafeToEvictNever      = "false"
)

// scheduling is where a member's pod may run.
type scheduling struct {
	annotations  map[string]string
	nodeSelector map[string]string
	tolerations  []corev1.Toleration
	affinity     *corev1.Affinity
}

// memberScheduling renders a member's node selection (docs/design/18-scale-out.md section 3).
// Without spec.placement it is exactly the template of the versions before SQLOP-19: the member's
// own nodeSelector, spec.tolerations, required anti-affinity on the host name, and no autoscaler
// annotation. With spec.placement: the pool selector with the member's selector merged over it,
// the placement's tolerations (spec.tolerations when it has none), required (OnePerNode) or
// preferred (Preferred) anti-affinity, and safe-to-evict=false in the template so every pod the
// StatefulSet creates carries it (review R4).
func memberScheduling(set *sqlv1alpha1.SQLInstanceSet, member sqlv1alpha1.InstanceSetMember) scheduling {
	term := corev1.PodAffinityTerm{
		LabelSelector: &metav1.LabelSelector{MatchLabels: PodSelectorLabels(set)},
		TopologyKey:   "kubernetes.io/hostname",
	}
	out := scheduling{
		annotations:  map[string]string{AnnotationConfigHash: hashOf(MemberMSSQLConf(set, member))},
		nodeSelector: maps.Clone(member.NodeSelector),
		tolerations:  set.Spec.Tolerations,
		affinity: &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{term},
		}},
	}
	p := set.Spec.Placement
	if p == nil {
		return out
	}
	out.annotations[SafeToEvictAnnotation] = SafeToEvictNever
	out.nodeSelector = maps.Clone(p.NodeSelector)
	maps.Copy(out.nodeSelector, member.NodeSelector)
	if len(p.Tolerations) > 0 {
		out.tolerations = p.Tolerations
	}
	if Spread(set) == sqlv1alpha1.SpreadPreferred {
		out.affinity = &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
			PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{Weight: 100, PodAffinityTerm: term}},
		}}
	}
	return out
}

// BuildStatefulSet builds the single-pod StatefulSet of one member. It has no owner reference,
// uses the OnDelete update strategy (only the operator restarts a SQL pod, one member at a
// time) and keeps the PVC when the StatefulSet is deleted or scaled. The container resources and
// mssql.conf are the member's effective size, so a member override changes only that member's
// template (and so only that member is restarted by the staged rollout).
func BuildStatefulSet(set *sqlv1alpha1.SQLInstanceSet, member sqlv1alpha1.InstanceSetMember) *appsv1.StatefulSet {
	podLabels := MemberLabels(set, member.Name)
	podLabels["app.kubernetes.io/managed-by"] = ManagedBy
	podLabels["app.kubernetes.io/name"] = "mssql"
	stsLabels := SetLabels(set)
	stsLabels[LabelMember] = member.Name

	one := int32(1)
	fsGroup := mssqlFSGroup
	grace := terminationGracePeriod
	endpointPort := EndpointPort(set)

	env := []corev1.EnvVar{
		{Name: "ACCEPT_EULA", Value: "Y"},
		mssqlPIDEnv(set),
		{Name: "MSSQL_SA_PASSWORD", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: set.Spec.SAPasswordSecretRef.DeepCopy()}},
		{Name: "MSSQL_ENABLE_HADR", Value: "1"},
		{Name: "MSSQL_TCP_PORT", Value: fmt.Sprintf("%d", SQLPort)},
	}

	execProbe := func(period, timeout, failures int32) *corev1.Probe {
		return &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				Exec: &corev1.ExecAction{Command: []string{"/bin/bash", "-c", probeScript}},
			},
			PeriodSeconds:    period,
			TimeoutSeconds:   timeout,
			FailureThreshold: failures,
		}
	}

	sched := memberScheduling(set, member)
	template := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels:      podLabels,
			Annotations: sched.annotations,
		},
		Spec: corev1.PodSpec{
			SecurityContext:               &corev1.PodSecurityContext{FSGroup: &fsGroup},
			TerminationGracePeriodSeconds: &grace,
			NodeSelector:                  sched.nodeSelector,
			Tolerations:                   sched.tolerations,
			ImagePullSecrets:              set.Spec.ImagePullSecrets,
			Affinity:                      sched.affinity,
			Containers: []corev1.Container{{
				Name:      ContainerName,
				Image:     set.Spec.Image,
				Env:       env,
				Resources: EffectiveResources(set, member),
				Ports: []corev1.ContainerPort{
					{Name: "mssql", ContainerPort: SQLPort, Protocol: corev1.ProtocolTCP},
					{Name: "hadr", ContainerPort: endpointPort, Protocol: corev1.ProtocolTCP},
				},
				VolumeMounts: []corev1.VolumeMount{
					{Name: DataVolumeName, MountPath: "/var/opt/mssql"},
					{Name: "mssql-conf", MountPath: "/var/opt/mssql/mssql.conf", SubPath: "mssql.conf"},
				},
				// No startup probe: it exists to hold off a liveness probe, and there is none. With it the
				// kubelet would kill a container whose listener is slow to open (long recovery on a large
				// volume); readiness alone keeps a starting member out of service without any restart.
				ReadinessProbe: execProbe(10, 5, 3),
			}},
			Volumes: []corev1.Volume{{
				Name:         "mssql-conf",
				VolumeSource: memberConfVolume(set, member),
			}},
		},
	}

	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      StatefulSetName(set, member.Name),
			Namespace: set.Namespace,
			Labels:    stsLabels,
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas:            &one,
			ServiceName:         HeadlessServiceName(set),
			PodManagementPolicy: appsv1.ParallelPodManagement,
			UpdateStrategy:      appsv1.StatefulSetUpdateStrategy{Type: appsv1.OnDeleteStatefulSetStrategyType},
			PersistentVolumeClaimRetentionPolicy: &appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy{
				WhenDeleted: appsv1.RetainPersistentVolumeClaimRetentionPolicyType,
				WhenScaled:  appsv1.RetainPersistentVolumeClaimRetentionPolicyType,
			},
			Selector: &metav1.LabelSelector{MatchLabels: MemberLabels(set, member.Name)},
			Template: template,
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{
				ObjectMeta: metav1.ObjectMeta{Name: DataVolumeName, Labels: MemberLabels(set, member.Name)},
				Spec: corev1.PersistentVolumeClaimSpec{
					AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					StorageClassName: set.Spec.Storage.StorageClassName,
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceStorage: set.Spec.Storage.Size},
					},
				},
			}},
		},
	}
	sts.Annotations = map[string]string{AnnotationTemplateHash: hashOf(sts.Spec.Template)}
	return sts
}
