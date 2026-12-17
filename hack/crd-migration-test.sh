#!/usr/bin/env bash
# Rehearses the v1alpha1 -> v1beta1 ClusterConnection migration on a throwaway
# kind cluster, so that "existing objects survive the upgrade" is shown rather
# than assumed.
#
# It runs the upgrade path the README documents, in order, and checks what each
# step leaves behind:
#
#   1. install the last published CRD chart, which serves v1alpha1 only, check
#      that the rewrite step is harmless while the inventory is empty,
#      and create a ClusterConnection through it, status included;
#   2. upgrade to the CRD chart in this tree, and read the object back through
#      both versions — same uid, same spec, same status;
#   3. confirm that dropping v1alpha1 is refused while objects may still be
#      stored at it, which is what protects anyone who skips step 4;
#   4. run the storage migration (rewrite every object, then trim
#      status.storedVersions), and read etcd directly to see the stored
#      apiVersion change;
#   5. drop v1alpha1 from the CRD, as the release after this one will, and
#      read the object back once more.
#
# Step 5 is a rehearsal of that later release, done here because the commands
# it depends on are the ones this release documents.
#
# It only ever runs against a kind cluster: it creates and rewrites objects and
# edits the CRD by hand, none of which belongs anywhere else.
set -euo pipefail

# The last published CRD chart, serving v1alpha1 only.
FROM_VERSION=${FROM_VERSION:-0.1.2}

NS=k2a-token-sync
CRD=clusterconnections.k2a-token-sync.io
ALPHA=clusterconnections.v1alpha1.k2a-token-sync.io
BETA=clusterconnections.v1beta1.k2a-token-sync.io
NAME=standalone-1

cd "$(dirname "$0")/.."

context=$(kubectl config current-context)
case "${context}" in
  kind-*) ;;
  *)
    echo "refusing to run against '${context}': this script only targets kind clusters" >&2
    exit 2
    ;;
esac

step() { echo "--- $*"; }
fail() {
  echo "::error::$*" >&2
  exit 1
}

# The parts of the object that must survive: identity, spec and status.
# Metadata like resourceVersion and managedFields legitimately changes on every
# rewrite, so it is left out.
snapshot() {
  kubectl get "$1" "${NAME}" --namespace "${NS}" -o json 2>/dev/null |
    jq -S '{uid: .metadata.uid, generation: .metadata.generation, spec, status}'
}

# What etcd actually holds. The API server answers in whatever version is asked
# for, so only the stored bytes say which version an object is stored at.
stored_version() {
  local pod
  pod=$(kubectl get pods --namespace kube-system -l component=etcd -o name | head -n1)
  kubectl exec --namespace kube-system "${pod}" -- etcdctl \
    --endpoints=https://127.0.0.1:2379 \
    --cacert=/etc/kubernetes/pki/etcd/ca.crt \
    --cert=/etc/kubernetes/pki/etcd/server.crt \
    --key=/etc/kubernetes/pki/etcd/server.key \
    get --print-value-only "/registry/k2a-token-sync.io/clusterconnections/${NS}/${NAME}" |
    jq -r .apiVersion
}

stored_versions() {
  kubectl get crd "${CRD}" -o jsonpath='{.status.storedVersions}'
}

step "install the published CRD chart ${FROM_VERSION}, which serves v1alpha1 only"
kubectl create namespace "${NS}"
helm install k2a-token-sync-crds oci://ghcr.io/krisiasty/charts/k2a-token-sync-crds \
  --version "${FROM_VERSION}" --namespace "${NS}" --wait
kubectl wait --for condition=established --timeout=60s "crd/${CRD}"

# kubectl versions differ here: some replace nothing and succeed, others fail
# with "no objects passed to replace". The README allows for both, so this
# accepts both, and fails on anything else.
step "the rewrite step on an empty inventory does nothing, as the README says"
if out=$(kubectl get clusterconnections.k2a-token-sync.io --all-namespaces -o json | kubectl replace -f - 2>&1); then
  echo "succeeded, having replaced nothing: '${out}'"
else
  echo "${out}"
  grep -q "no objects passed to replace" <<<"${out}" || fail "an empty inventory failed for a reason the README does not give"
fi

step "create a ClusterConnection through v1alpha1, with a status"
sed 's#k2a-token-sync.io/v1beta1#k2a-token-sync.io/v1alpha1#' examples/cluster-connection.yaml |
  kubectl apply -f -
kubectl patch "${ALPHA}" "${NAME}" --namespace "${NS}" --subresource=status --type=merge -p '{
  "status": {
    "observedGeneration": 1,
    "secret": "cluster-standalone-1",
    "tokenExpiresAt": "2027-01-01T00:00:00Z",
    "conditions": [{
      "type": "Ready", "status": "True", "reason": "Ready", "message": "rehearsal",
      "observedGeneration": 1, "lastTransitionTime": "2026-12-01T00:00:00Z"
    }]
  }
}'
before=$(snapshot "${ALPHA}")
[ "$(jq -r .status.secret <<<"${before}")" = "cluster-standalone-1" ] || fail "the status write did not take"
[ "$(stored_version)" = "k2a-token-sync.io/v1alpha1" ] || fail "expected the object stored at v1alpha1"

step "upgrade to the CRD chart in this tree"
helm upgrade k2a-token-sync-crds charts/k2a-token-sync-crds --namespace "${NS}" --wait
kubectl wait --for condition=established --timeout=60s "crd/${CRD}"

[ "$(snapshot "${BETA}")" = "${before}" ] || fail "the object read through v1beta1 differs from what was written"
[ "$(snapshot "${ALPHA}")" = "${before}" ] || fail "the object read through v1alpha1 differs from what was written"
warnings=$(kubectl get "${ALPHA}" "${NAME}" --namespace "${NS}" -o name 2>&1 >/dev/null)
grep -q "deprecated" <<<"${warnings}" ||
  fail "reading through v1alpha1 printed no deprecation warning"
[ "$(stored_version)" = "k2a-token-sync.io/v1alpha1" ] ||
  fail "the upgrade alone should not have rewritten the object"
echo "storedVersions after the upgrade: $(stored_versions)"

step "a v1alpha1 manifest still applies, and changes nothing"
sed 's#k2a-token-sync.io/v1beta1#k2a-token-sync.io/v1alpha1#' examples/cluster-connection.yaml |
  kubectl apply -f -
[ "$(snapshot "${BETA}")" = "${before}" ] || fail "re-applying the v1alpha1 manifest changed the object"

# The CRD the release after this one will ship: v1alpha1 gone. Without its
# resourceVersion, so the replace further down is not refused as a conflict with
# the storedVersions patch made in between.
without_alpha=$(kubectl get crd "${CRD}" -o json |
  jq 'del(.status, .metadata.resourceVersion) | .spec.versions |= map(select(.name != "v1alpha1"))')

step "dropping v1alpha1 before migrating is refused"
if out=$(kubectl replace --dry-run=server -f - <<<"${without_alpha}" 2>&1); then
  fail "the API server accepted a CRD without v1alpha1 while storedVersions still lists it"
fi
echo "${out}"
grep -q "storedVersions" <<<"${out}" || fail "refused, but not for the expected reason"

step "migrate storage, exactly as the README says"
kubectl get clusterconnections.k2a-token-sync.io --all-namespaces -o json | kubectl replace -f -
kubectl patch crd "${CRD}" --subresource=status --type=merge \
  -p '{"status":{"storedVersions":["v1beta1"]}}'

[ "$(stored_version)" = "k2a-token-sync.io/v1beta1" ] || fail "the object is still stored at $(stored_version)"
[ "$(stored_versions)" = '["v1beta1"]' ] || fail "storedVersions is $(stored_versions)"
[ "$(snapshot "${BETA}")" = "${before}" ] || fail "the migration changed the object"

step "drop v1alpha1, as the next release will"
kubectl replace -f - <<<"${without_alpha}"
if kubectl get "${ALPHA}" "${NAME}" --namespace "${NS}" >/dev/null 2>&1; then
  fail "v1alpha1 is still served"
fi
[ "$(snapshot "${BETA}")" = "${before}" ] || fail "the object did not survive dropping v1alpha1"

echo "--- the object survived every step:"
echo "${before}"
