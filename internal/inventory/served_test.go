package inventory

import (
	"errors"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	fakediscovery "k8s.io/client-go/discovery/fake"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

// clientListingWith answers every list of ClusterConnections with err.
func clientListingWith(err error) *Client {
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{GroupVersionResource: "ClusterConnectionList"},
	)
	dyn.PrependReactor("list", "clusterconnections", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, err
	})
	return NewClient(dyn, testNamespace)
}

// discoveryServing lists the given group-versions, the way the API server's
// discovery does for every CRD version it serves.
func discoveryServing(groupVersions ...string) discovery.DiscoveryInterface {
	disc := &fakediscovery.FakeDiscovery{Fake: &k8stesting.Fake{}}
	for _, gv := range groupVersions {
		disc.Resources = append(disc.Resources, &metav1.APIResourceList{GroupVersion: gv})
	}
	return disc
}

var notFound = apierrors.NewNotFound(schema.GroupResource{Resource: "clusterconnections"}, "")

// A CRD that still serves only v1alpha1 answers a list at this build's version
// with NotFound, as no CRD does — but its objects are all still there. Taking
// it for an absent CRD is what would let remove fall back and bootstrap skip
// its duplicate check, so it gets its own answer.
func TestCheckServedReportsACRDThatPredatesThisBuild(t *testing.T) {
	t.Parallel()

	err := clientListingWith(notFound).CheckServed(t.Context(), discoveryServing("k2a-token-sync.io/v1alpha1"))
	if !errors.Is(err, ErrOutdated) {
		t.Fatalf("CheckServed = %v, want ErrOutdated", err)
	}
}

// With no CRD there is no API group in discovery and no object anywhere, which
// is the one case where cleaning up by default names is safe.
func TestCheckServedReportsAMissingCRD(t *testing.T) {
	t.Parallel()

	err := clientListingWith(notFound).CheckServed(t.Context(), discoveryServing("apps/v1"))
	if !errors.Is(err, ErrNotInstalled) {
		t.Fatalf("CheckServed = %v, want ErrNotInstalled", err)
	}
}

// When discovery cannot be read, which of the two it is stays unknown, and an
// unknown must not pass for the harmless one.
func TestCheckServedDoesNotGuessWhenDiscoveryFails(t *testing.T) {
	t.Parallel()

	disc := &fakediscovery.FakeDiscovery{Fake: &k8stesting.Fake{}}
	disc.AddReactor("get", "group", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("discovery unavailable")
	})

	err := clientListingWith(notFound).CheckServed(t.Context(), disc)
	if !errors.Is(err, ErrNotServed) || errors.Is(err, ErrNotInstalled) {
		t.Fatalf("CheckServed = %v, want ErrNotServed and not ErrNotInstalled", err)
	}
}

// An empty namespace is an empty list, not an unserved version: the very first
// bootstrap, and a remove of the last connection, both start from one.
func TestCheckServedAcceptsAnEmptyInventory(t *testing.T) {
	t.Parallel()

	if err := newTestClient().CheckServed(t.Context(), discoveryServing()); err != nil {
		t.Fatalf("CheckServed on an empty, served inventory = %v, want nil", err)
	}
}

// "Could not ask" is not "not served". A missing permission or a transient
// failure is the caller's own reads' to report, in their own context; reporting
// it here as an old CRD would send the operator to upgrade a chart that is fine.
func TestCheckServedLeavesOtherErrorsToTheCaller(t *testing.T) {
	t.Parallel()

	forbidden := apierrors.NewForbidden(schema.GroupResource{Resource: "clusterconnections"}, "", errors.New("no"))
	if err := clientListingWith(forbidden).CheckServed(t.Context(), discoveryServing()); err != nil {
		t.Fatalf("CheckServed on a forbidden list = %v, want nil", err)
	}
}
