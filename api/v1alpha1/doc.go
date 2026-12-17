// Package v1alpha1 is the deprecated first version of the ClusterConnection API.
//
// It is still served so that manifests written against it keep applying, but it
// is no longer stored and k2a-token-sync neither reads nor writes it: v1beta1 is
// both. It is scheduled for removal no earlier than v1.0.0 and not before
// March 2027, the same date its deprecation warning gives.
//
// It carries no types of its own. Spec and status are v1beta1's, so the schema
// the API server serves for both versions is identical by construction, and the
// CRD can convert between them with strategy None — a change of apiVersion and
// nothing else. A schema difference between the two would need a conversion
// webhook, which is a large amount of machinery to acquire by accident;
// TestServedVersionsShareOneSchema fails if one appears.
//
// Go code importing this package keeps compiling for as long as it exists:
// everything it exported before v1beta1 is still exported, as a deprecated alias
// of the v1beta1 declaration of the same name.
//
// +groupName=k2a-token-sync.io
package v1alpha1
