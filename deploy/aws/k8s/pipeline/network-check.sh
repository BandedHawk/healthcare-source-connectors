#!/usr/bin/env bash
# Network policies on the PoC (docs/security/NETWORK.md §9, KNOWN-GAPS §6): checks that EKS enforces the
# pipeline's policies (pipeline/namespace.yaml, infra/namespace.yaml), by connections from probe pods:
#   - in the pipeline's namespace (sdh-<pipeline>) and sdh-fhir, which take those namespaces' policies, as every
#     pod there does: DNS, Postgres, PgBouncer, Kafka's SASL_SSL listener and 443 outside the VPC are reached;
#     another port of Kafka's pod, a pod of the same namespace, the Kubernetes API, another node's kubelet, the
#     instance metadata service and port 80 outside are not. The pod's own node is reached: the VPC CNI lets a pod's
#     own node through whatever the policies say, which the kubelet's probes need (NETWORK.md §2, §9); its kubelet
#     still asks for credentials, which the pods don't mount;
#   - in a namespace of their own, sdh-netcheck, without the label the shared services admit: Postgres, Kafka and
#     the pipeline's pods are not reached, though port 80 outside is (so what is refused is the policies' doing).
# A connection is reached if it opens or is refused by the far end, and blocked if it times out: the VPC CNI drops
# what a policy forbids. The probe pods run busybox, as the restricted pod security standard requires, and are
# deleted at the end, with sdh-netcheck. Prints each probe and a count; exits non-zero if any isn't as expected.
# No data is read or sent.
set -euo pipefail

STATE="${SDH_POC_STATE:-$HOME/.local/state/sdh-poc}"
export KUBECONFIG="$STATE/kubeconfig"   # always the PoC's, never a sandbox's
P="${SDH_PIPELINES:-ccda-push}"; P="${P%% *}"; N="sdh-$P"
IMAGE="${SDH_NETCHECK_IMAGE:-public.ecr.aws/docker/library/busybox:1.37}"
REGION="${AWS_REGION:-us-east-2}"
failures=0

say() { printf '>> %s\n' "$*"; }

# pod <namespace> <name> <command>: a busybox pod as the restricted standard allows, running <command>.
pod() {
  kubectl apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata: { name: $2, namespace: $1, labels: { app: netcheck } }
spec:
  automountServiceAccountToken: false
  restartPolicy: Never
  securityContext: { runAsNonRoot: true, runAsUser: 65534, runAsGroup: 65534, seccompProfile: { type: RuntimeDefault } }
  containers:
    - name: probe
      image: $IMAGE
      command: [sh, -c, "$3"]
      resources: { requests: { cpu: 10m, memory: 16Mi }, limits: { cpu: 100m, memory: 32Mi } }
      securityContext: { allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: { drop: [ALL] } }
EOF
}

cleanup() {
  kubectl -n "$N" delete pod netcheck netcheck-listen --ignore-not-found --wait=false >/dev/null 2>&1 || true
  kubectl -n sdh-fhir delete pod netcheck --ignore-not-found --wait=false >/dev/null 2>&1 || true
  kubectl delete namespace sdh-netcheck --ignore-not-found --wait=false >/dev/null 2>&1 || true
}
trap cleanup EXIT

# probe <namespace> <what> <host> <port> <reached|blocked>: one connection from that namespace's probe pod.
probe() {
  local out got
  out="$(kubectl -n "$1" exec netcheck -- sh -c "nc -w 4 $3 $4 </dev/null; echo rc=\$?" 2>&1 | tr -d '\0' || true)"
  if [[ "$out" == *rc=0* || "$out" == *[Rr]efused* ]]; then got=reached; else got=blocked; fi
  if [[ "$got" == "$5" ]]; then
    printf '  ok   %-12s %-44s %s\n' "$1" "$2" "$got"
  else
    printf '  FAIL %-12s %-44s %s, expected %s\n' "$1" "$2" "$got" "$5"
    failures=$((failures + 1))
  fi
}

# resolves <namespace> <name>: DNS from that namespace's probe pod.
resolves() {
  if kubectl -n "$1" exec netcheck -- nslookup "$2" >/dev/null 2>&1; then
    printf '  ok   %-12s %-44s %s\n' "$1" "DNS ($2)" resolved
  else
    printf '  FAIL %-12s %-44s %s\n' "$1" "DNS ($2)" "not resolved"
    failures=$((failures + 1))
  fi
}

# An earlier run's probes are gone before these start, so none is taken for a new one.
kubectl -n "$N" delete pod netcheck netcheck-listen --ignore-not-found --wait=true >/dev/null 2>&1 || true
kubectl -n sdh-fhir delete pod netcheck --ignore-not-found --wait=true >/dev/null 2>&1 || true
kubectl delete namespace sdh-netcheck --ignore-not-found --wait=true >/dev/null 2>&1 || true
say "Starting probe pods in $N, sdh-fhir and sdh-netcheck"
kubectl create namespace sdh-netcheck >/dev/null 2>&1 || true
kubectl label namespace sdh-netcheck --overwrite pod-security.kubernetes.io/enforce=restricted >/dev/null
pod "$N" netcheck-listen "nc -lk -p 8080"
for ns in "$N" sdh-fhir sdh-netcheck; do pod "$ns" netcheck "sleep 900"; done
# A probe pod not ready, Pending for want of room on a busy cluster say, is reported as that: a probe through it
# would read as blocked, or the listener as not listening, which is the network's fault (2026-12-15).
for p in "$N/netcheck" "sdh-fhir/netcheck" "sdh-netcheck/netcheck" "$N/netcheck-listen"; do
  if ! kubectl -n "${p%/*}" wait --for=condition=Ready "pod/${p#*/}" --timeout=180s >/dev/null 2>&1; then
    printf 'network-check: probe pod %s not ready after 3 minutes (%s); nothing probed\n' "$p" \
      "$(kubectl -n "${p%/*}" get pod "${p#*/}" -o jsonpath='{.status.phase} {.status.conditions[?(@.type=="PodScheduled")].message}' 2>/dev/null)" >&2
    exit 2
  fi
done
listen="$(kubectl -n "$N" get pod netcheck-listen -o jsonpath='{.status.podIP}')"
kafka="$(kubectl -n sdh-infra get pod kafka-0 -o jsonpath='{.status.podIP}')"
api="$(kubectl -n default get svc kubernetes -o jsonpath='{.spec.clusterIP}')"
sts="sts.$REGION.amazonaws.com"

say "Probes (reached: opened or refused by the far end; blocked: timed out)"
# The listener is up once nc listens, a moment after its pod is ready: tried for up to 40 s.
kubectl -n "$N" exec netcheck-listen -- sh -c "for i in \$(seq 1 20); do
    nc -w 2 127.0.0.1 8080 </dev/null && exit 0; sleep 2; done; exit 1" >/dev/null 2>&1 \
  && printf '  ok   %-12s %-44s %s\n' "$N" "the listener, from its own pod (control)" reached \
  || { printf '  FAIL %-12s %-44s %s\n' "$N" "the listener, from its own pod (control)" "not listening"
       failures=$((failures + 1)); }
for ns in "$N" sdh-fhir; do
  resolves "$ns" kafka.sdh-infra.svc.cluster.local
  probe "$ns" "Postgres (5432)" postgres.sdh-infra 5432 reached
  probe "$ns" "PgBouncer (5432)" pgbouncer.sdh-infra 5432 reached
  probe "$ns" "Kafka SASL_SSL (9094)" kafka.sdh-infra 9094 reached
  probe "$ns" "Kafka's pod, another port (9092)" "$kafka" 9092 blocked
  probe "$ns" "AWS STS outside (443)" "$sts" 443 reached
  probe "$ns" "outside, port 80" 1.1.1.1 80 blocked
  probe "$ns" "instance metadata (80)" 169.254.169.254 80 blocked
  probe "$ns" "Kubernetes API (443)" "$api" 443 blocked
  self="$(kubectl -n "$ns" get pod netcheck -o jsonpath='{.status.hostIP}')"
  probe "$ns" "its own node's kubelet (10250; the CNI's)" "$self" 10250 reached
  probe "$ns" "another node's kubelet (10250)" "$(kubectl get nodes -o jsonpath='{range .items[*]}{.status.addresses[?(@.type=="InternalIP")].address}{"\n"}{end}' | grep -vx "$self" | head -1)" 10250 blocked
  probe "$ns" "a pod of $N (8080)" "$listen" 8080 blocked
done
probe sdh-netcheck "outside, port 80 (control)" 1.1.1.1 80 reached
probe sdh-netcheck "Postgres (5432)" postgres.sdh-infra 5432 blocked
probe sdh-netcheck "PgBouncer (5432)" pgbouncer.sdh-infra 5432 blocked
probe sdh-netcheck "Kafka SASL_SSL (9094)" kafka.sdh-infra 9094 blocked
probe sdh-netcheck "a pod of $N (8080)" "$listen" 8080 blocked

if (( failures > 0 )); then
  say "network-check: $failures probe(s) not as expected"
  exit 1
fi
say "network-check: every probe as expected"
