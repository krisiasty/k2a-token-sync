package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/yaml"

	"github.com/krisiasty/k2a-token-sync/api/v1beta1"
	"github.com/krisiasty/k2a-token-sync/internal/config"
	"github.com/krisiasty/k2a-token-sync/internal/inventory"
)

// The rendered manifest is a user-facing artifact: --print writes it to stdout for
// committing to a repository. So its exact shape is pinned here — a stray
// "status: {}" or a defaulted field frozen into the file would be a regression a
// reader would have to notice by eye.
func TestRenderedConnectionIsMinimalAndComplete(t *testing.T) {
	t.Parallel()

	cluster, err := config.BootstrapCluster(config.BootstrapClusterInput{
		Name:     "standalone-1",
		Endpoint: "10.1.0.10",
	})
	if err != nil {
		t.Fatalf("BootstrapCluster returned unexpected error: %v", err)
	}

	raw, err := renderConnection(cluster, "k2a-token-sync", false)
	if err != nil {
		t.Fatalf("renderConnection returned unexpected error: %v", err)
	}
	got := string(raw)

	want := `apiVersion: k2a-token-sync.io/v1beta1
kind: ClusterConnection
metadata:
  name: standalone-1
  namespace: k2a-token-sync
spec:
  endpoint: 10.1.0.10:6443
  secretName: cluster-standalone-1
`
	if got != want {
		t.Errorf("rendered manifest differs.\n--- got ---\n%s\n--- want ---\n%s", got, want)
	}

	// Status belongs to k2a-token-sync; a stanza for it in a committed file is an
	// invitation to edit something the tool owns.
	if strings.Contains(got, "status") {
		t.Error("the manifest carries a status stanza")
	}
	// Defaults come from the CRD schema at admission. Emitting them here would
	// freeze today's values into a file that outlives them.
	for _, field := range []string{"tokenTTL", "selfTokenTTL", "expiryWarnThreshold", "serviceAccount"} {
		if strings.Contains(got, field) {
			t.Errorf("the manifest sets %q, which should be left to the schema's default", field)
		}
	}
}

// What is printed must be what would be applied, or --print and the default mode
// would diverge and only one of them would be tested by anything.
func TestPrintedManifestMatchesWhatWouldBeApplied(t *testing.T) {
	t.Parallel()

	cluster, err := config.BootstrapCluster(config.BootstrapClusterInput{
		Name:     "standalone-1",
		Endpoint: "cluster.example.com:8443",
	})
	if err != nil {
		t.Fatalf("BootstrapCluster returned unexpected error: %v", err)
	}

	applied := connectionFor(cluster, "k2a-token-sync", false)

	raw, err := renderConnection(cluster, "k2a-token-sync", false)
	if err != nil {
		t.Fatalf("renderConnection returned unexpected error: %v", err)
	}
	var printed v1beta1.ClusterConnection
	if err := yaml.UnmarshalStrict(raw, &printed); err != nil {
		t.Fatalf("the rendered manifest does not decode into the API type: %v", err)
	}

	if printed.Name != applied.Name || printed.Namespace != applied.Namespace {
		t.Errorf("identity differs: printed %s/%s, applied %s/%s",
			printed.Namespace, printed.Name, applied.Namespace, applied.Name)
	}
	if !reflect.DeepEqual(printed.Spec, applied.Spec) {
		t.Errorf("spec differs:\nprinted %+v\napplied %+v", printed.Spec, applied.Spec)
	}
}

// Delegated bootstrap hands this artifact to a different team, so it must be a
// complete, directly applicable contract rather than prose approximating what
// the ordinary bootstrap path would create.
func TestRenderedDownstreamManifestIsCompleteAndManaged(t *testing.T) {
	t.Parallel()

	cluster, err := config.BootstrapCluster(config.BootstrapClusterInput{
		Name:                    "delegated-1",
		Endpoint:                "delegated-1.example.com",
		ServiceAccountName:      "argocd-delegated",
		ServiceAccountNamespace: "cluster-access",
		SelfServiceAccountName:  "token-sync-delegated",
		ClusterRole:             "argocd-restricted",
	})
	if err != nil {
		t.Fatalf("BootstrapCluster returned unexpected error: %v", err)
	}

	raw, err := renderDownstreamManifest(cluster)
	if err != nil {
		t.Fatalf("renderDownstreamManifest returned unexpected error: %v", err)
	}
	documents := strings.Split(strings.TrimSpace(string(raw)), "\n---\n")
	want := []struct {
		apiVersion string
		kind       string
		name       string
		namespace  string
	}{
		{"v1", "ServiceAccount", "argocd-delegated", "cluster-access"},
		{"rbac.authorization.k8s.io/v1", "ClusterRoleBinding", "argocd-delegated-role-binding", ""},
		{"v1", "ServiceAccount", "token-sync-delegated", "cluster-access"},
		{"rbac.authorization.k8s.io/v1", "ClusterRole", "token-sync-delegated", ""},
		{"rbac.authorization.k8s.io/v1", "ClusterRoleBinding", "token-sync-delegated", ""},
	}
	if len(documents) != len(want) {
		t.Fatalf("manifest has %d YAML documents, want %d:\n%s", len(documents), len(want), raw)
	}

	for i, document := range documents {
		var object unstructured.Unstructured
		if err := yaml.UnmarshalStrict([]byte(document), &object); err != nil {
			t.Fatalf("document %d is not valid Kubernetes YAML: %v\n%s", i+1, err, document)
		}
		if object.GetAPIVersion() != want[i].apiVersion || object.GetKind() != want[i].kind ||
			object.GetName() != want[i].name || object.GetNamespace() != want[i].namespace {
			t.Errorf("document %d identity = %s %s %s/%s, want %s %s %s/%s",
				i+1, object.GetAPIVersion(), object.GetKind(), object.GetNamespace(), object.GetName(),
				want[i].apiVersion, want[i].kind, want[i].namespace, want[i].name)
		}
		if object.GetLabels()["app.kubernetes.io/managed-by"] != "k2a-token-sync" {
			t.Errorf("document %d (%s) lacks the managed-by label", i+1, object.GetName())
		}
	}

	// The chosen ArgoCD role has to reach both the ArgoCD binding and the self
	// role's narrowly-scoped bind grant. Dropping either would apply cleanly but
	// leave completion or the first repair unable to work.
	for _, needle := range []string{
		"name: argocd-restricted",
		"resourceNames:\n  - argocd-restricted",
		"resources:\n  - serviceaccounts/token",
	} {
		if !strings.Contains(string(raw), needle) {
			t.Errorf("downstream manifest does not contain %q:\n%s", needle, raw)
		}
	}
}

// A scoped registration's manifest has to carry its scoping. --print exists so
// the object can live in git, and one that silently dropped the fields would
// apply as an unscoped, cluster-admin registration — the exact thing the
// operator was avoiding, arriving as a surprise the first time the manifest is
// re-applied rather than at the moment it was written.
func TestARenderedManifestCarriesItsScoping(t *testing.T) {
	t.Parallel()

	yes := true
	cluster, err := config.BootstrapCluster(config.BootstrapClusterInput{
		Name:             "standalone-1",
		Endpoint:         "10.1.0.10",
		ClusterRole:      "argocd-restricted",
		Namespaces:       []string{"team-a", "team-b"},
		ClusterResources: &yes,
	})
	if err != nil {
		t.Fatalf("BootstrapCluster returned unexpected error: %v", err)
	}

	raw, err := renderConnection(cluster, "k2a-token-sync", false)
	if err != nil {
		t.Fatalf("renderConnection returned unexpected error: %v", err)
	}
	got := string(raw)

	for _, want := range []string{"clusterRole: argocd-restricted", "team-a", "team-b", "clusterResources: true"} {
		if !strings.Contains(got, want) {
			t.Errorf("the manifest does not carry %q:\n%s", want, got)
		}
	}

	// What is printed must still be what would be applied.
	var printed v1beta1.ClusterConnection
	if err := yaml.UnmarshalStrict(raw, &printed); err != nil {
		t.Fatalf("the rendered manifest does not decode into the API type: %v", err)
	}
	applied := connectionFor(cluster, "k2a-token-sync", false)
	if !reflect.DeepEqual(printed.Spec, applied.Spec) {
		t.Errorf("spec differs:\nprinted %+v\napplied %+v", printed.Spec, applied.Spec)
	}
}

// The counterpart, and the reason clusterRole is emitted conditionally: an
// unscoped bootstrap must produce exactly the manifest it always produced.
// Naming cluster-admin explicitly would freeze today's default into a file that
// outlives it, which is why tokenTTL and serviceAccount are left out too.
func TestAnUnscopedManifestStatesNoScoping(t *testing.T) {
	t.Parallel()

	cluster, err := config.BootstrapCluster(config.BootstrapClusterInput{
		Name: "standalone-1", Endpoint: "10.1.0.10",
	})
	if err != nil {
		t.Fatalf("BootstrapCluster returned unexpected error: %v", err)
	}
	raw, err := renderConnection(cluster, "k2a-token-sync", false)
	if err != nil {
		t.Fatalf("renderConnection returned unexpected error: %v", err)
	}
	for _, field := range []string{"clusterRole", "namespaces", "clusterResources"} {
		if strings.Contains(string(raw), field) {
			t.Errorf("the manifest states %q, which should be left to the schema's default:\n%s", field, raw)
		}
	}
}

// connectionAt builds a stored ClusterConnection for a named endpoint. Distinct
// from remove_test.go's fixture, which pins every connection to one endpoint
// because the endpoint is not what those tests vary.
func connectionAt(name, endpoint string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "k2a-token-sync.io/v1beta1",
		"kind":       "ClusterConnection",
		"metadata":   map[string]any{"name": name, "namespace": "k2a-token-sync"},
		"spec":       map[string]any{"endpoint": endpoint},
	}}
}

func inventoryOf(objects ...runtime.Object) dynamic.Interface {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{inventory.GroupVersionResource: "ClusterConnectionList"},
		objects...,
	)
}

func bootstrapClusterFor(t *testing.T, name, endpoint string) config.Cluster {
	t.Helper()
	cluster, err := config.BootstrapCluster(config.BootstrapClusterInput{Name: name, Endpoint: endpoint})
	if err != nil {
		t.Fatalf("BootstrapCluster returned unexpected error: %v", err)
	}
	return cluster
}

// Bootstrap is where a duplicate can still be prevented. Afterwards there is
// nothing to prevent: both objects exist, k2a-token-sync stops both of them, and
// the cluster that was working goes down with the one that was added by mistake.
func TestBootstrapRefusesToRegisterAClusterTwice(t *testing.T) {
	t.Parallel()

	err := refuseDuplicateEndpoint(t.Context(),
		inventoryOf(connectionAt("prod", "10.1.0.10:6443")), discoveryServing(),
		"k2a-token-sync",
		bootstrapClusterFor(t, "prod-copy", "10.1.0.10"),
		true, &steps{w: io.Discard})
	if err == nil {
		t.Fatal("bootstrap accepted a second ClusterConnection for a cluster already registered")
	}
	// Naming the existing object is the whole value of refusing here: without it
	// the operator knows only that something is in the way.
	if !strings.Contains(err.Error(), "prod") {
		t.Errorf("the refusal does not name the existing connection: %v", err)
	}
	if !strings.Contains(err.Error(), "Nothing has been changed") {
		t.Errorf("the refusal does not say the cluster was left alone: %v", err)
	}
}

// Re-running bootstrap for a cluster already in the inventory is the documented
// way to change one — to rotate a credential or re-scope a registration. It is
// the same object, not a second claim, and treating it as a duplicate would make
// every connection unmaintainable the moment it existed.
func TestBootstrapStaysIdempotentForAClusterItAlreadyRegisters(t *testing.T) {
	t.Parallel()

	if err := refuseDuplicateEndpoint(t.Context(),
		inventoryOf(connectionAt("prod", "10.1.0.10:6443")), discoveryServing(),
		"k2a-token-sync",
		bootstrapClusterFor(t, "prod", "10.1.0.10"),
		true, &steps{w: io.Discard}); err != nil {
		t.Errorf("re-running bootstrap for an existing cluster was refused: %v", err)
	}
}

// inventoryListingWith answers every list of ClusterConnections with err.
func inventoryListingWith(err error) dynamic.Interface {
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{inventory.GroupVersionResource: "ClusterConnectionList"},
	)
	dyn.PrependReactor("list", "clusterconnections",
		func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, err
		})
	return dyn
}

// notServed is how the API server answers a list at a version it does not
// serve — whether the CRD is too old or not there at all.
var notServed = apierrors.NewNotFound(schema.GroupResource{Resource: "clusterconnections"}, "")

// discoveryServing lists the given group-versions, the way the API server's
// discovery does for every CRD version it serves. With none, the ClusterConnection
// API group is absent, as it is with no CRD installed.
func discoveryServing(groupVersions ...string) discovery.DiscoveryInterface {
	disc := &fakediscovery.FakeDiscovery{Fake: &k8stesting.Fake{}}
	for _, gv := range groupVersions {
		disc.Resources = append(disc.Resources, &metav1.APIResourceList{GroupVersion: gv})
	}
	return disc
}

// listPredatingCRD makes client's discovery list the ClusterConnection API group
// at v1alpha1 only, as it does while the installed CRD predates v1beta1.
func listPredatingCRD(t *testing.T, client *kubefake.Clientset) {
	t.Helper()
	disc, ok := client.Discovery().(*fakediscovery.FakeDiscovery)
	if !ok {
		t.Fatalf("the fake clientset's discovery is a %T, not a FakeDiscovery", client.Discovery())
	}
	disc.Resources = []*metav1.APIResourceList{{GroupVersion: "k2a-token-sync.io/v1alpha1"}}
}

// predatingCRD is discovery for a CRD that serves only v1alpha1.
func predatingCRD() discovery.DiscoveryInterface {
	return discoveryServing("k2a-token-sync.io/v1alpha1")
}

// An inventory that cannot be read is not evidence of a duplicate, and refusing
// on it would block a bootstrap the final apply may well complete. It warns and
// proceeds; the daemon still catches what this misses.
func TestBootstrapProceedsWhenTheInventoryCannotBeRead(t *testing.T) {
	t.Parallel()

	forbidden := apierrors.NewForbidden(schema.GroupResource{Resource: "clusterconnections"}, "",
		errors.New("no list permission"))

	var out strings.Builder
	if err := refuseDuplicateEndpoint(t.Context(), inventoryListingWith(forbidden), discoveryServing(), "k2a-token-sync",
		bootstrapClusterFor(t, "first", "10.1.0.10"), true, &steps{w: &out}); err != nil {
		t.Fatalf("bootstrap refused because it could not read the inventory: %v", err)
	}
	// Proceeding silently would be worse than refusing: the one check that could
	// have caught a duplicate did not run, and nobody would know.
	if !strings.Contains(out.String(), "unknown") {
		t.Errorf("nothing was said about the check that could not run: %q", out.String())
	}
}

// A CRD that predates this build still holds every connection, only unreadable
// at this version, so whether this cluster is already registered cannot be
// checked. That holds with --print as much as without: printing is how a
// duplicate gets applied by someone else. So it is refused either way, before
// anything is provisioned, with the remedy rather than a bare 404.
func TestBootstrapRefusesACRDThatPredatesThisBuild(t *testing.T) {
	t.Parallel()

	for _, willApply := range []bool{true, false} {
		err := refuseDuplicateEndpoint(t.Context(), inventoryListingWith(notServed), predatingCRD(), "k2a-token-sync",
			bootstrapClusterFor(t, "first", "10.1.0.10"), willApply, &steps{w: io.Discard})
		if !errors.Is(err, inventory.ErrOutdated) {
			t.Fatalf("willApply=%v: refuseDuplicateEndpoint = %v, want ErrOutdated", willApply, err)
		}
		if !strings.Contains(err.Error(), "k2a-token-sync-crds") || !strings.Contains(err.Error(), "Nothing has been changed") {
			t.Errorf("willApply=%v: the refusal does not name the remedy and say nothing changed: %v", willApply, err)
		}
	}
}

// With no CRD at all the apply at the end is certain to fail, and by then the
// downstream identities exist and the credential is stored. So it is refused
// here, before any of that.
func TestBootstrapRefusesToApplyWithoutACRD(t *testing.T) {
	t.Parallel()

	err := refuseDuplicateEndpoint(t.Context(), inventoryListingWith(notServed), discoveryServing(), "k2a-token-sync",
		bootstrapClusterFor(t, "first", "10.1.0.10"), true, &steps{w: io.Discard})
	if !errors.Is(err, inventory.ErrNotInstalled) {
		t.Fatalf("refuseDuplicateEndpoint = %v, want ErrNotInstalled", err)
	}
}

// With --print and no CRD there is no connection to duplicate, and someone else
// applies the manifest — maybe once the CRD is in place. Refusing would serve
// nobody; saying so does.
func TestBootstrapPrintWarnsAboutAMissingCRD(t *testing.T) {
	t.Parallel()

	var out strings.Builder
	if err := refuseDuplicateEndpoint(t.Context(), inventoryListingWith(notServed), discoveryServing(), "k2a-token-sync",
		bootstrapClusterFor(t, "first", "10.2.0.20"), false, &steps{w: &out}); err != nil {
		t.Fatalf("bootstrap --print refused over a missing CRD: %v", err)
	}
	if !strings.Contains(out.String(), "k2a-token-sync-crds") {
		t.Errorf("nothing was said about the CRD the manifest needs: %q", out.String())
	}
}

func selfIdentityTestCluster() config.Cluster {
	return config.Cluster{
		Name:                   "standalone-1",
		ServiceAccount:         config.ServiceAccountRef{Namespace: "kube-system", Name: "argocd-manager"},
		SelfServiceAccountName: "k2a-token-sync",
	}
}

func foreignSelfClusterRole() *rbacv1.ClusterRole {
	return &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{
		Name:   "k2a-token-sync",
		Labels: map[string]string{"app.kubernetes.io/managed-by": "Helm"},
	}}
}

func forbidSelfIdentityReads(client *kubefake.Clientset) {
	client.PrependReactor("get", "clusterroles", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "clusterroles"}, "k2a-token-sync", errors.New("no"))
	})
}

// The refusal has to say that nothing was changed, and it has to stop bootstrap
// in both the normal mode and --print-downstream. Applying that manifest would
// overwrite the foreign ClusterRole.
func TestCheckSelfIdentityRefusesAForeignClusterRole(t *testing.T) {
	t.Parallel()

	for _, printDownstream := range []bool{false, true} {
		client := kubefake.NewSimpleClientset(foreignSelfClusterRole())
		err := checkSelfIdentity(context.Background(), client, selfIdentityTestCluster(), &steps{w: io.Discard},
			false, printDownstream, false)
		if err == nil {
			t.Fatalf("printDownstream=%v: a foreign clusterrole was accepted", printDownstream)
		}
		if !strings.Contains(err.Error(), "not created by k2a-token-sync") ||
			!strings.Contains(err.Error(), "Nothing has been changed") {
			t.Errorf("printDownstream=%v: unexpected error: %v", printDownstream, err)
		}
	}
}

// A foreign ClusterRoleBinding is refused in the same way as a foreign
// ClusterRole. A refusal must not write anything.
func TestCheckSelfIdentityRefusesAForeignBindingWithoutWriting(t *testing.T) {
	t.Parallel()

	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "k2a-token-sync"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "k2a-token-sync"},
		Subjects: []rbacv1.Subject{{
			Kind: rbacv1.ServiceAccountKind, Name: "k2a-token-sync", Namespace: "k2a-token-sync",
		}},
	}
	for _, printDownstream := range []bool{false, true} {
		client := kubefake.NewSimpleClientset(binding)
		err := checkSelfIdentity(context.Background(), client, selfIdentityTestCluster(), &steps{w: io.Discard},
			false, printDownstream, false)
		if err == nil || !strings.Contains(err.Error(), "not bound to serviceaccount kube-system/k2a-token-sync") ||
			!strings.Contains(err.Error(), "Nothing has been changed") {
			t.Errorf("printDownstream=%v: unexpected error: %v", printDownstream, err)
		}
		for _, a := range client.Actions() {
			if a.GetVerb() != "get" {
				t.Errorf("printDownstream=%v: a refused check made a %s call", printDownstream, a.GetVerb())
			}
		}
	}
}

// A credential that cannot read ClusterRoles gets a warning in every mode.
// Only --print-downstream says that applying the manifest overwrites a role.
func TestCheckSelfIdentityWarnsWhenTheClusterRolesCannotBeRead(t *testing.T) {
	t.Parallel()

	for _, printDownstream := range []bool{false, true} {
		var warnings bytes.Buffer
		client := kubefake.NewSimpleClientset()
		forbidSelfIdentityReads(client)
		err := checkSelfIdentity(context.Background(), client, selfIdentityTestCluster(), &steps{w: &warnings},
			false, printDownstream, false)
		if err != nil {
			t.Fatalf("printDownstream=%v: a forbidden read must only warn: %v", printDownstream, err)
		}
		if !strings.Contains(warnings.String(), "could not check") {
			t.Errorf("printDownstream=%v: no warning was printed: %q", printDownstream, warnings.String())
		}
		if got := strings.Contains(warnings.String(), "replaces the rules"); got != printDownstream {
			t.Errorf("printDownstream=%v: overwrite warning printed = %v: %q", printDownstream, got, warnings.String())
		}
	}
}

// A dry run creates nothing, so its warning must not say that it will.
func TestCheckSelfIdentityWarningNamesTheDryRun(t *testing.T) {
	t.Parallel()

	var warnings bytes.Buffer
	client := kubefake.NewSimpleClientset()
	forbidSelfIdentityReads(client)
	if err := checkSelfIdentity(context.Background(), client, selfIdentityTestCluster(), &steps{w: &warnings},
		false, false, true); err != nil {
		t.Fatalf("a forbidden read must only warn: %v", err)
	}
	if !strings.Contains(warnings.String(), "a real run may still stop") {
		t.Errorf("the warning does not name the dry run: %q", warnings.String())
	}
}

// Any other read error, such as a network failure, says nothing about a
// conflict. --print-downstream must not suggest one.
func TestCheckSelfIdentityReportsOtherReadErrorsAsThey(t *testing.T) {
	t.Parallel()

	newClient := func() *kubefake.Clientset {
		client := kubefake.NewSimpleClientset()
		client.PrependReactor("get", "clusterroles", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewServiceUnavailable("try later")
		})
		return client
	}

	var warnings bytes.Buffer
	err := checkSelfIdentity(context.Background(), newClient(), selfIdentityTestCluster(), &steps{w: &warnings}, false, true, false)
	if err != nil {
		t.Fatalf("--print-downstream must go on: %v", err)
	}
	if strings.Contains(warnings.String(), "replaces the rules") || !strings.Contains(warnings.String(), "try later") {
		t.Errorf("the warning must give the error and nothing more: %q", warnings.String())
	}

	err = checkSelfIdentity(context.Background(), newClient(), selfIdentityTestCluster(), &steps{w: io.Discard}, false, false, false)
	if err == nil || !strings.Contains(err.Error(), "checking for an existing k2a-token-sync ClusterRole") {
		t.Fatalf("the normal mode must stop and say what failed: %v", err)
	}
}

// --complete is for a cluster whose identities an administrator applied by
// hand. They may not carry our label, so the check must not look at them.
func TestCheckSelfIdentityIsSkippedByComplete(t *testing.T) {
	t.Parallel()

	client := kubefake.NewSimpleClientset(foreignSelfClusterRole())
	if err := checkSelfIdentity(context.Background(), client, selfIdentityTestCluster(), &steps{w: io.Discard}, true, false, false); err != nil {
		t.Fatalf("--complete must skip the check: %v", err)
	}
	if n := len(client.Actions()); n != 0 {
		t.Errorf("--complete made %d API calls, want none", n)
	}
}

// A clean result must be visible. Otherwise a dry run cannot show that the
// check ran, and --complete looks the same as a pass.
func TestCheckSelfIdentityReportsACleanResult(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer
	client := kubefake.NewSimpleClientset()
	if err := checkSelfIdentity(context.Background(), client, selfIdentityTestCluster(), &steps{w: &out}, false, false, true); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out.String(), "self identity") {
		t.Errorf("a clean result printed nothing: %q", out.String())
	}

	out.Reset()
	if err := checkSelfIdentity(context.Background(), client, selfIdentityTestCluster(), &steps{w: &out}, true, false, false); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.Len() != 0 {
		t.Errorf("--complete must print nothing: %q", out.String())
	}
}
