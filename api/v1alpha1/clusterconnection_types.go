package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/krisiasty/k2a-token-sync/api/v1beta1"
)

// The doc comment and markers on ClusterConnection repeat v1beta1's on purpose:
// the comment becomes the schema's description and the markers its printer
// columns, and TestServedVersionsShareOneSchema requires both versions to match.

// ClusterConnection declares how to reach one downstream cluster, how to
// authenticate to it, and how long the credentials it publishes should live.
//
// Deleting one stops maintenance. It deliberately does not delete the generated
// ArgoCD Secret: k2a-token-sync holds no delete permission in ArgoCD's namespace, so
// removing that Secret stays an explicit operator action.
//
// +kubebuilder:object:root=true
// +kubebuilder:deprecatedversion:warning="k2a-token-sync.io/v1alpha1 ClusterConnection is deprecated and will be removed no earlier than v1.0.0 and not before March 2027; use k2a-token-sync.io/v1beta1"
// +kubebuilder:resource:shortName=ccon,categories=argocd
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Endpoint",type=string,JSONPath=`.spec.endpoint`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Self Valid",type=string,JSONPath=`.status.conditions[?(@.type=="SelfCredentialValid")].status`
// A date column is rendered by kubectl as time *elapsed*, which is negative for
// anything in the future and prints as "<invalid>". Both of these are expiries,
// so they are strings and show the timestamp itself. Age below is a real date
// column, and correct as one.
// +kubebuilder:printcolumn:name="Token Expires",type=string,JSONPath=`.status.tokenExpiresAt`
// +kubebuilder:printcolumn:name="Self Expires",type=string,JSONPath=`.status.selfCredentialExpiresAt`
// +kubebuilder:printcolumn:name="Cert Days",type=integer,JSONPath=`.status.servingCertDaysRemaining`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type ClusterConnection struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   v1beta1.ClusterConnectionSpec   `json:"spec,omitempty"`
	Status v1beta1.ClusterConnectionStatus `json:"status,omitempty"`
}

// ClusterConnectionList is the list form returned when polling the API.
//
// +kubebuilder:object:root=true
type ClusterConnectionList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []ClusterConnection `json:"items"`
}
