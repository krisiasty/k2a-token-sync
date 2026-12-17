// Package v1beta1 defines the ClusterConnection API.
//
// The types here exist for two consumers: controller-gen, which generates the
// CRD schema from them, and k2a-token-sync, which converts listed objects into them
// with runtime.DefaultUnstructuredConverter. There is deliberately no generated
// clientset, no deepcopy code and no scheme registration — the dynamic client
// needs none of it, and each of those would be another artifact to keep in step.
//
// v1beta1 is the storage version and the only one this binary reads or writes.
// The deprecated v1alpha1 is still served, with the same schema, so manifests
// written against it keep applying until it is removed; see api/v1alpha1 for
// why the two must not diverge.
//
// +groupName=k2a-token-sync.io
package v1beta1
