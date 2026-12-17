package inventory

import (
	"errors"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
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

// A CRD that does not serve this build's version answers a list with NotFound,
// which a list of a served resource never does. That is the one answer that
// means "not served", and the one a Get cannot give: there it also means the
// object is gone.
func TestCheckServedReportsAVersionTheAPIServerDoesNotServe(t *testing.T) {
	t.Parallel()

	notFound := apierrors.NewNotFound(schema.GroupResource{Resource: "clusterconnections"}, "")
	err := clientListingWith(notFound).CheckServed(t.Context())
	if !errors.Is(err, ErrNotServed) {
		t.Fatalf("CheckServed = %v, want ErrNotServed", err)
	}
}

// An empty namespace is an empty list, not an unserved version: the very first
// bootstrap, and a remove of the last connection, both start from one.
func TestCheckServedAcceptsAnEmptyInventory(t *testing.T) {
	t.Parallel()

	if err := newTestClient().CheckServed(t.Context()); err != nil {
		t.Fatalf("CheckServed on an empty, served inventory = %v, want nil", err)
	}
}

// "Could not ask" is not "not served". A missing permission or a transient
// failure is the caller's own reads' to report, in their own context; reporting
// it here as an old CRD would send the operator to upgrade a chart that is fine.
func TestCheckServedLeavesOtherErrorsToTheCaller(t *testing.T) {
	t.Parallel()

	forbidden := apierrors.NewForbidden(schema.GroupResource{Resource: "clusterconnections"}, "", errors.New("no"))
	if err := clientListingWith(forbidden).CheckServed(t.Context()); err != nil {
		t.Fatalf("CheckServed on a forbidden list = %v, want nil", err)
	}
}
