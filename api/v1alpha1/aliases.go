package v1alpha1

import "github.com/krisiasty/k2a-token-sync/api/v1beta1"

// Everything else this package exported before v1beta1 existed, kept so that Go
// code importing it goes on compiling until the package is removed along with
// the version. Each is the v1beta1 declaration under its old name: the schemas
// are identical, so there is nothing to translate, only names to keep.
//
// The set is frozen at what v1alpha1 exported. Anything added to v1beta1 from
// here on is v1beta1's alone; a deprecated package does not grow.

// ClusterConnectionSpec is v1beta1.ClusterConnectionSpec under its v1alpha1 name.
//
// Deprecated: use v1beta1.ClusterConnectionSpec.
type ClusterConnectionSpec = v1beta1.ClusterConnectionSpec

// ClusterConnectionStatus is v1beta1.ClusterConnectionStatus under its v1alpha1 name.
//
// Deprecated: use v1beta1.ClusterConnectionStatus.
type ClusterConnectionStatus = v1beta1.ClusterConnectionStatus

// ServiceAccountRef is v1beta1.ServiceAccountRef under its v1alpha1 name.
//
// Deprecated: use v1beta1.ServiceAccountRef.
type ServiceAccountRef = v1beta1.ServiceAccountRef

// The condition types, reasons and annotation, each the v1beta1 constant under
// its v1alpha1 name.
//
// Deprecated: use the constant of the same name in v1beta1.
const (
	ConditionReady                   = v1beta1.ConditionReady
	ConditionServingCertificateValid = v1beta1.ConditionServingCertificateValid
	ConditionSelfCredentialValid     = v1beta1.ConditionSelfCredentialValid
	ConditionConflict                = v1beta1.ConditionConflict
	ConditionSecretExclusivelyOwned  = v1beta1.ConditionSecretExclusivelyOwned
	ConditionSchemaCurrent           = v1beta1.ConditionSchemaCurrent
	ReasonReady                      = v1beta1.ReasonReady
	ReasonAwaitingCredential         = v1beta1.ReasonAwaitingCredential
	ReasonCredentialExpired          = v1beta1.ReasonCredentialExpired
	ReasonEndpointUnreachable        = v1beta1.ReasonEndpointUnreachable
	ReasonCertificateInvalid         = v1beta1.ReasonCertificateInvalid
	ReasonCredentialRejected         = v1beta1.ReasonCredentialRejected
	ReasonCredentialReplaced         = v1beta1.ReasonCredentialReplaced
	ReasonSecretNameConflict         = v1beta1.ReasonSecretNameConflict
	ReasonInvalidSpec                = v1beta1.ReasonInvalidSpec
	ReasonEndpointConflict           = v1beta1.ReasonEndpointConflict
	ReasonPermissionDenied           = v1beta1.ReasonPermissionDenied
	ReasonRoleRefImmutable           = v1beta1.ReasonRoleRefImmutable
	ReasonSchemaOutdated             = v1beta1.ReasonSchemaOutdated
	ReasonSchemaUnverified           = v1beta1.ReasonSchemaUnverified
	ReasonReconcileFailed            = v1beta1.ReasonReconcileFailed
	ReasonRenewalMintFailed          = v1beta1.ReasonRenewalMintFailed
	ReasonRenewalUnverified          = v1beta1.ReasonRenewalUnverified
	ReasonRenewalNotStored           = v1beta1.ReasonRenewalNotStored
	ReasonSelfCredentialExpiring     = v1beta1.ReasonSelfCredentialExpiring
	ReasonForeignFieldManager        = v1beta1.ReasonForeignFieldManager
	ReasonAdoptedRegistration        = v1beta1.ReasonAdoptedRegistration
	AnnotationAdopted                = v1beta1.AnnotationAdopted
	ReasonCredentialReissued         = v1beta1.ReasonCredentialReissued
	ReasonIdentityRestored           = v1beta1.ReasonIdentityRestored
	ReasonRenewalRecovered           = v1beta1.ReasonRenewalRecovered
	ReasonReconciliationResumed      = v1beta1.ReasonReconciliationResumed
)
