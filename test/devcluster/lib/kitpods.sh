#!/usr/bin/env bash
# shellcheck shell=bash
# Manifests of the kit's own pods (seed jobs, load generators, watcher, outsider, fault injectors).
# Every object carries the kit label so teardown finds it. Kit pods stay off the member nodes
# (a drained or lost member node must not take the ledger with it) and tolerate the control plane
# taint (kind runs them there).

kit_pod_spec_common() { # indent 2 inside "spec:"
  cat <<EOF
  securityContext:
    runAsNonRoot: true
    runAsUser: 65532
    seccompProfile: {type: RuntimeDefault}
  affinity:
    nodeAffinity:
      requiredDuringSchedulingIgnoredDuringExecution:
        nodeSelectorTerms:
        - matchExpressions:
          - {key: $L_MEMBER, operator: DoesNotExist}
  tolerations:
  - {key: node-role.kubernetes.io/control-plane, operator: Exists, effect: NoSchedule}
  imagePullSecrets:
  - name: sqlop-dev-ghcr
EOF
}

kit_container_security() { # indent 4 inside a container
  cat <<EOF
    securityContext:
      allowPrivilegeEscalation: false
      readOnlyRootFilesystem: true
      capabilities: {drop: [ALL]}
EOF
}

# seed_job_yaml MEMBER SIZE_MB DB...: one Job seeding the databases whose preferred primary is MEMBER,
# directly on that member (as sa; the pod is a "sql-job" client of the set's ingress policy).
seed_job_yaml() {
  local member="$1" size="$2"; shift 2
  local dbargs="" d
  for d in "$@"; do dbargs+="        - --db=$d"$'\n'; done
  cat <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: kit-seed-$member
  namespace: $NS_SQL
  labels: {$KIT_LABEL_KEY: $KIT_LABEL_VAL}
spec:
  backoffLimit: 3
  ttlSecondsAfterFinished: 86400
  template:
    metadata:
      labels: {$KIT_LABEL_KEY: $KIT_LABEL_VAL, $L_INSTANCE_SET: $SET, $L_ROLE: sql-job}
    spec:
      restartPolicy: OnFailure
$(kit_pod_spec_common | sed 's/^/    /')
      containers:
      - name: seed
        image: $KIT_IMAGE
        args:
        - seed
        - --host=$(member_host "$member")
        - --password-file=/creds/password
        - --size-mb=$size
${dbargs%$'\n'}
        resources: {requests: {cpu: 50m, memory: 32Mi}, limits: {memory: 128Mi}}
$(kit_container_security | sed 's/^/    /')
        volumeMounts: [{name: creds, mountPath: /creds, readOnly: true}]
      volumes:
      - name: creds
        secret: {secretName: $SA_SECRET}
EOF
}

# watch_pod_yaml DB...: role sampler and write probe on every member (sql-job client).
watch_pod_yaml() {
  local dbargs="" d m
  for d in "$@"; do dbargs+="    - --db=$d"$'\n'; done
  for m in "${MEMBERS[@]}"; do dbargs+="    - --member=$m=$(member_host "$m")"$'\n'; done
  cat <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: kit-watch
  namespace: $NS_SQL
  labels: {$KIT_LABEL_KEY: $KIT_LABEL_VAL, $L_INSTANCE_SET: $SET, $L_ROLE: sql-job, sqlop-devkit/component: watch}
spec:
  restartPolicy: Always
$(kit_pod_spec_common)
  containers:
  - name: watch
    image: $KIT_IMAGE
    args:
    - watch
    - --password-file=/creds/password
    - --out=/watch/watch.jsonl
${dbargs%$'\n'}
    resources: {requests: {cpu: 50m, memory: 32Mi}, limits: {memory: 128Mi}}
$(kit_container_security)
    volumeMounts:
    - {name: creds, mountPath: /creds, readOnly: true}
    - {name: watch, mountPath: /watch}
  volumes:
  - name: creds
    secret: {secretName: $SA_SECRET}
  - name: watch
    emptyDir: {}
EOF
}

# load_pod_yaml NS SECRET TARGET...: one load generator; TARGETs are sqlkit --target values.
# SECRET is mounted at /creds (the sa Secret, or the tenant login Secret written by the operator).
load_pod_yaml() {
  local ns="$1" secret="$2"; shift 2
  local args="" ann t
  for t in "$@"; do args+="    - --target=$t"$'\n'; done
  ann=$(IFS=';'; echo "$*")
  cat <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: kit-load
  namespace: $ns
  labels: {$KIT_LABEL_KEY: $KIT_LABEL_VAL, sqlop-devkit/component: load}
  annotations:
    sqlop-devkit/targets: "$ann"
spec:
  restartPolicy: Always
$(kit_pod_spec_common)
  containers:
  - name: load
    image: $KIT_IMAGE
    args:
    - load
    - --ledger-dir=/ledger
    - --interval=${LOAD_INTERVAL:-200ms}
${args%$'\n'}
    resources: {requests: {cpu: 50m, memory: 32Mi}, limits: {memory: 128Mi}}
$(kit_container_security)
    volumeMounts:
    - {name: creds, mountPath: /creds, readOnly: true}
    - {name: ledger, mountPath: /ledger}
  volumes:
  - name: creds
    secret: {secretName: $secret}
  - name: ledger
    emptyDir: {}
EOF
}

# probe_pod_yaml NS NAME: an idle sqlkit pod used for network checks (tcpcheck through exec).
probe_pod_yaml() {
  cat <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: $2
  namespace: $1
  labels: {$KIT_LABEL_KEY: $KIT_LABEL_VAL, sqlop-devkit/component: probe}
spec:
  restartPolicy: Always
$(kit_pod_spec_common)
  containers:
  - name: probe
    image: $KIT_IMAGE
    args: [sleep]
    resources: {requests: {cpu: 10m, memory: 16Mi}, limits: {memory: 64Mi}}
$(kit_container_security)
EOF
}

# all load targets, by load generator
load_targets_sa() {
  local g
  for g in kit-bravo-shop kit-delta-long-name-0123456789-0123456789-0123456789-012345 kit-echo kit-foxtrot; do
    printf 'name=%s,db=%s,host=%s,user=sa,passwordFile=/creds/password\n' "$g" "${GROUP_DB[$g]}" "$(group_service_host "$g")"
  done
}
