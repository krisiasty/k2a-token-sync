// Package downstream performs the work that happens inside a managed
// cluster: provisioning the identities ArgoCD and k2a-token-sync authenticate as,
// minting bound tokens, reading the cluster CA, and probing the API server's
// serving certificate.
package downstream

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
)

const (
	// rootCAConfigMap is projected into every namespace by the kube-controller-manager
	// and is the canonical in-cluster source of the API server's CA bundle.
	rootCAConfigMap = "kube-root-ca.crt"
	rootCAKey       = "ca.crt"

	// clusterAdminRole is the built-in role bound to the identity ArgoCD uses.
	clusterAdminRole = "cluster-admin"

	handshakeTimeout = 10 * time.Second
)

// ManagedByLabel marks every object this tool creates in a downstream cluster,
// so an operator can find and remove them.
var ManagedByLabel = map[string]string{"app.kubernetes.io/managed-by": "k2a-token-sync"}

func serviceAccount(namespace, name string) *corev1.ServiceAccount {
	return &corev1.ServiceAccount{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceAccount"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels:    ManagedByLabel,
		},
	}
}

func clusterRoleBinding(bindingName, clusterRole, saNamespace, saName string) *rbacv1.ClusterRoleBinding {
	return &rbacv1.ClusterRoleBinding{
		TypeMeta:   metav1.TypeMeta{APIVersion: rbacv1.SchemeGroupVersion.String(), Kind: "ClusterRoleBinding"},
		ObjectMeta: metav1.ObjectMeta{Name: bindingName, Labels: ManagedByLabel},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     clusterRole,
		},
		Subjects: []rbacv1.Subject{{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      saName,
			Namespace: saNamespace,
		}},
	}
}

func selfClusterRole(name, clusterRole string) *rbacv1.ClusterRole {
	return &rbacv1.ClusterRole{
		TypeMeta:   metav1.TypeMeta{APIVersion: rbacv1.SchemeGroupVersion.String(), Kind: "ClusterRole"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: ManagedByLabel},
		Rules:      selfRules(clusterRole),
	}
}

// IdentityObjects returns the complete downstream contract bootstrap installs.
// The imperative and delegated bootstrap paths both use these constructors, so
// the printable manifest cannot drift from what ordinary provisioning creates.
func IdentityObjects(namespace, argocdName, selfName, clusterRole string) []runtime.Object {
	return []runtime.Object{
		serviceAccount(namespace, argocdName),
		clusterRoleBinding(argocdName+"-role-binding", clusterRole, namespace, argocdName),
		serviceAccount(namespace, selfName),
		selfClusterRole(selfName, clusterRole),
		clusterRoleBinding(selfName, selfName, namespace, selfName),
	}
}

// Repairs records what EnsureArgoCDIdentity had to put back.
//
// The two are reported separately because they mean different things. A
// recreated ServiceAccount invalidates every token ever issued for it — bound
// tokens carry the account's UID — so whatever ArgoCD is holding stopped working
// the moment the old one was deleted, and a replacement must be minted. A
// recreated binding restores permissions to a token that still authenticates
// perfectly well, and needs nothing further.
type Repairs struct {
	ServiceAccount bool
	Binding        bool
}

// Any reports whether anything had to be put back, which is never expected in
// steady state: bootstrap created both, and nothing but a person removes them.
func (r Repairs) Any() bool {
	return r.ServiceAccount || r.Binding
}

// Token is a freshly minted ServiceAccount token.
type Token struct {
	Value     string
	ExpiresAt time.Time
}

// ServingCert describes the certificate the API server presents at its direct
// endpoint — the one ArgoCD will have to trust.
type ServingCert struct {
	NotAfter time.Time
	Subject  string
	Serial   string

	// TrustedByCA reports whether the presented chain verifies against the
	// cluster CA we are about to publish as ArgoCD's caData.
	TrustedByCA bool

	// HostnameError is set when the certificate carries no SAN matching the
	// configured endpoint. This is the single most common reason direct access
	// fails: a serving certificate typically covers the node addresses and
	// in-cluster names, but not a VIP, load balancer or FQDN unless it was
	// explicitly included when the certificate was issued.
	HostnameError error
}

// DaysRemaining is the whole days left before the serving certificate expires.
func (s ServingCert) DaysRemaining() int {
	return int(time.Until(s.NotAfter).Hours() / 24)
}

// EnsureServiceAccount creates a ServiceAccount if it is missing, and returns
// whether it had to be created.
func EnsureServiceAccount(ctx context.Context, client kubernetes.Interface, namespace, name string) (bool, error) {
	_, err := client.CoreV1().ServiceAccounts(namespace).Get(ctx, name, metav1.GetOptions{})
	if err == nil {
		return false, nil
	}
	if !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("getting serviceaccount %s/%s: %w", namespace, name, err)
	}

	sa := serviceAccount(namespace, name)
	if _, err := client.CoreV1().ServiceAccounts(namespace).Create(ctx, sa, metav1.CreateOptions{}); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return false, nil
		}
		return false, fmt.Errorf("creating serviceaccount %s/%s: %w", namespace, name, err)
	}
	return true, nil
}

// ErrRoleRefImmutable means the binding exists but references a different
// ClusterRole than the connection asks for.
//
// It is a sentinel so the caller can report it as its own condition reason
// rather than as an unclassified failure: the remedy is specific, and an
// operator who has just edited spec.clusterRole deserves to be told exactly
// what is required rather than left to read a raw API error.
var ErrRoleRefImmutable = errors.New("clusterrolebinding references a different role")

// checkExistingBinding says why an existing binding cannot be used for
// saNamespace/saName and clusterRole. It returns nil if the binding can be used.
// EnsureClusterRoleBinding and CheckSelfIdentity both call it, so a dry run and
// a real run give the same answer.
//
// It compares the role name only. The API server accepts only ClusterRole as
// the kind of a ClusterRoleBinding's roleRef.
func checkExistingBinding(existing *rbacv1.ClusterRoleBinding, clusterRole, saNamespace, saName string) error {
	bindingName := existing.Name
	if existing.RoleRef.Name != clusterRole {
		return fmt.Errorf("%w: %s binds %q but this connection asks for %q. "+
			"A roleRef is immutable, so the binding has to be replaced, and k2a-token-sync holds "+
			"bind on %q alone — re-run 'k2a-token-sync bootstrap --replace-binding' for this cluster, "+
			"which has the credentials for both. ArgoCD keeps working until its credential expires",
			ErrRoleRefImmutable, bindingName, existing.RoleRef.Name, clusterRole, existing.RoleRef.Name)
	}
	for _, s := range existing.Subjects {
		if s.Kind == rbacv1.ServiceAccountKind && s.Name == saName && s.Namespace == saNamespace {
			return nil
		}
	}
	return fmt.Errorf("clusterrolebinding %s does not include serviceaccount %s/%s; resolve manually",
		bindingName, saNamespace, saName)
}

// EnsureClusterRoleBinding binds a ServiceAccount to a ClusterRole, creating the
// binding if absent. An existing binding that points elsewhere is reported
// rather than silently rewritten — that would be an unexpected privilege change.
//
// It is also not something this process could do if it wanted to. A roleRef is
// immutable, so the binding would have to be deleted and recreated, and this
// identity holds bind on the previous role only — bootstrap wrote that grant
// when the cluster was provisioned. Both halves of the remedy therefore need
// bootstrap, which is what the error says.
func EnsureClusterRoleBinding(ctx context.Context, client kubernetes.Interface, bindingName, clusterRole, saNamespace, saName string) (bool, error) {
	existing, err := client.RbacV1().ClusterRoleBindings().Get(ctx, bindingName, metav1.GetOptions{})
	if err == nil {
		if err := checkExistingBinding(existing, clusterRole, saNamespace, saName); err != nil {
			return false, err
		}
		return false, nil
	}
	if !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("getting clusterrolebinding %s: %w", bindingName, err)
	}

	binding := clusterRoleBinding(bindingName, clusterRole, saNamespace, saName)
	if _, err := client.RbacV1().ClusterRoleBindings().Create(ctx, binding, metav1.CreateOptions{}); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return false, nil
		}
		return false, fmt.Errorf("creating clusterrolebinding %s: %w", bindingName, err)
	}
	return true, nil
}

// EnsureArgoCDIdentity provisions the ServiceAccount ArgoCD authenticates as and
// binds it to clusterRole, which defaults to cluster-admin — what `argocd
// cluster add` installs, and what every registration bound before the role
// could be chosen.
//
// The role is a parameter rather than the constant because a connection may
// name a narrower one. Note that changing it on a cluster already provisioned
// is refused by EnsureClusterRoleBinding rather than applied: roleRef is
// immutable, and this identity holds bind on the previous role only.
func EnsureArgoCDIdentity(ctx context.Context, client kubernetes.Interface, namespace, name, clusterRole string) (Repairs, error) {
	var repairs Repairs

	// An empty role means a caller left the field unset: no configuration path
	// produces one, since the schema defaults it and FromSpec falls back. Binding
	// to "" would create a ClusterRoleBinding granting nothing, and the failure
	// would surface much later as ArgoCD getting 403s against a registration that
	// looks perfectly healthy. Refusing here names the bug instead, the way
	// MintToken refuses a zero lifetime.
	if clusterRole == "" {
		return repairs, fmt.Errorf("refusing to bind %s/%s to an empty ClusterRole: "+
			"the role to bind was never set", namespace, name)
	}

	created, err := EnsureServiceAccount(ctx, client, namespace, name)
	if err != nil {
		return repairs, err
	}
	repairs.ServiceAccount = created

	bound, err := EnsureClusterRoleBinding(ctx, client, name+"-role-binding", clusterRole, namespace, name)
	if err != nil {
		return repairs, err
	}
	repairs.Binding = bound

	return repairs, nil
}

// MintToken requests a bound token for a ServiceAccount.
//
// The API server may cap the lifetime below what we ask for
// (--service-account-max-token-expiration), so the returned expiry is the
// authoritative one and callers must schedule against it rather than the request.
func MintToken(ctx context.Context, client kubernetes.Interface, namespace, name string, ttl time.Duration) (*Token, error) {
	// A zero TTL means a caller left the field unset, since no configuration path
	// can produce one. The API server rejects it as "may not specify a duration
	// less than 10 minutes", which sends whoever reads that towards the cluster
	// rather than towards the bug.
	if ttl <= 0 {
		return nil, fmt.Errorf("refusing to mint a token for %s/%s with a lifetime of %s: "+
			"the requested lifetime was never set", namespace, name, ttl)
	}

	request := &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{
			// ExpirationSeconds is a *int64 so the field can be left unset;
			// The built-in new(expr) covers that without a helper.
			ExpirationSeconds: new(int64(ttl.Seconds())),
		},
	}

	result, err := client.CoreV1().ServiceAccounts(namespace).
		CreateToken(ctx, name, request, metav1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("minting token for serviceaccount %s/%s: %w", namespace, name, err)
	}
	if result.Status.Token == "" {
		return nil, fmt.Errorf("token request for %s/%s returned an empty token", namespace, name)
	}

	return &Token{
		Value:     result.Status.Token,
		ExpiresAt: result.Status.ExpirationTimestamp.Time,
	}, nil
}

// CanActAsClusterAdmin asks the API server what the caller may do, using the
// caller's own credential.
//
// A SelfSubjectAccessReview needs no permission of its own — every authenticated
// identity may ask about itself — which is what makes it usable as a proof that a
// freshly minted token works. Two separate facts come out of one call: that the
// request was authenticated at all, which is the error return, and what the
// identity is authorised for, which is the boolean.
//
// The question asked is deliberately the broadest one. ArgoCD's identity is bound
// to cluster-admin and applies arbitrary manifests, so "may I do anything to
// anything" is precisely the permission it is supposed to hold, and the one a
// binding left dangling by a deleted ClusterRole would no longer grant.
func CanActAsClusterAdmin(ctx context.Context, client kubernetes.Interface) (bool, error) {
	review := &authorizationv1.SelfSubjectAccessReview{
		Spec: authorizationv1.SelfSubjectAccessReviewSpec{
			ResourceAttributes: &authorizationv1.ResourceAttributes{
				Verb:     "*",
				Group:    "*",
				Resource: "*",
			},
		},
	}

	result, err := client.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx, review, metav1.CreateOptions{})
	if err != nil {
		return false, fmt.Errorf("asking the API server what this credential may do: %w", err)
	}
	return result.Status.Allowed, nil
}

// selfRules are the only permissions k2a-token-sync needs in a downstream cluster
// after bootstrap: maintain ArgoCD's identity, mint tokens for it, and read the
// cluster CA.
//
// Note that the right to mint a token for a cluster-admin ServiceAccount is
// itself equivalent to cluster-admin. This grant is narrow for auditability and
// to avoid handing out direct read access to every Secret in the cluster — not
// because it is unprivileged.
//
// These are ClusterRole rules, so they carry no namespace: the binding needs to
// cover kube-root-ca.crt in whichever namespace the ServiceAccounts live in.
func selfRules(clusterRole string) []rbacv1.PolicyRule {
	return []rbacv1.PolicyRule{
		{
			APIGroups: []string{""},
			Resources: []string{"serviceaccounts"},
			Verbs:     []string{"get", "create"},
		},
		{
			APIGroups: []string{""},
			Resources: []string{"serviceaccounts/token"},
			Verbs:     []string{"create"},
		},
		{
			APIGroups: []string{rbacv1.GroupName},
			Resources: []string{"clusterrolebindings"},
			Verbs:     []string{"get", "create"},
		},
		// Creating that binding needs more than permission to create bindings.
		// Kubernetes refuses any binding that would grant permissions the creator
		// does not itself hold, unless it holds 'bind' on the referenced role — so
		// without this rule, restoring a deleted argocd-manager binding fails with
		// "attempting to grant RBAC permissions not currently held" on every pass,
		// forever. The create above is the half that was already here; this is the
		// half that makes it work.
		//
		// It reads like a privilege escalation and is very nearly not one. The rule
		// immediately above this comment already lets this identity mint a token for
		// argocd-manager, which is bound to cluster-admin — so, as the note at the
		// top of this function says, it is cluster-admin-equivalent already. What
		// this adds is the ability to re-point that one named role at the same
		// subject it was pointed at before.
		//
		// ResourceNames is what keeps that true, and is not optional: 'bind' without
		// it would let this identity grant *any* role in the cluster to any subject,
		// which is a genuinely larger power than the one being repaired.
		{
			APIGroups:     []string{rbacv1.GroupName},
			Resources:     []string{"clusterroles"},
			ResourceNames: []string{clusterRole},
			Verbs:         []string{"bind"},
		},
		{
			APIGroups:     []string{""},
			Resources:     []string{"configmaps"},
			ResourceNames: []string{rootCAConfigMap},
			Verbs:         []string{"get"},
		},
	}
}

// EnsureSelfIdentity provisions the identity k2a-token-sync itself uses in a
// standalone cluster, together with its ClusterRole and binding.
func EnsureSelfIdentity(ctx context.Context, client kubernetes.Interface, namespace, name, clusterRole string) error {
	// Same reasoning as EnsureArgoCDIdentity: an empty role here would write a
	// bind rule naming no role, which grants nothing and fails only later, when
	// something deletes ArgoCD's binding and it cannot be restored.
	if clusterRole == "" {
		return fmt.Errorf("refusing to provision %s/%s with an empty ClusterRole: "+
			"the role it must be able to bind was never set", namespace, name)
	}

	// Look for a conflict before writing anything. A foreign binding to this
	// role name would give the role's rules to its subjects as soon as the role
	// exists. A failed read is not a conflict. The steps below make their own
	// checks and report their own errors.
	binding, err := inspectSelfIdentity(ctx, client, namespace, name)
	if IsSelfIdentityConflict(err) {
		return err
	}

	if _, err := EnsureServiceAccount(ctx, client, namespace, name); err != nil {
		return err
	}

	role := selfClusterRole(name, clusterRole)
	if _, err := client.RbacV1().ClusterRoles().Create(ctx, role, metav1.CreateOptions{}); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("creating clusterrole %s: %w", name, err)
		}
		if err := updateOwnClusterRole(ctx, client, role); err != nil {
			return err
		}
	}

	// The check above already accepted a binding that exists.
	if binding != nil {
		return nil
	}
	_, err = EnsureClusterRoleBinding(ctx, client, name, name, namespace, name)
	return err
}

// updateOwnClusterRole replaces the rules of an existing ClusterRole, but only
// if k2a-token-sync created it.
//
// Changing a ClusterRole changes the permissions of every subject bound to it.
// If someone else created a ClusterRole with this name, it is bound to their
// subjects, and rewriting it would give those subjects k2a-token-sync's
// permissions. Those permissions include minting a token for any
// ServiceAccount, so they are close to cluster-admin.
//
// This happened with charts 0.8.0 and 0.9.0 (issue #116). Their ClusterRole
// had the same name as the default --self-serviceaccount. Running bootstrap
// against the cluster the chart was installed on gave these permissions to the
// controller's own ServiceAccount.
//
// The update includes the resourceVersion of the object that was checked. If
// the object changes between the check and the update, the API server rejects
// the update instead of overwriting the change.
func updateOwnClusterRole(ctx context.Context, client kubernetes.Interface, role *rbacv1.ClusterRole) error {
	existing, err := client.RbacV1().ClusterRoles().Get(ctx, role.Name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("getting clusterrole %s: %w", role.Name, err)
	}
	if !isManaged(existing.Labels) {
		return errForeignClusterRole(role.Name)
	}

	role = role.DeepCopy()
	role.ResourceVersion = existing.ResourceVersion
	if _, err := client.RbacV1().ClusterRoles().Update(ctx, role, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("updating clusterrole %s: %w", role.Name, err)
	}
	return nil
}

// selfIdentityConflict is the error for an existing object that stops bootstrap
// from provisioning the self identity. Use IsSelfIdentityConflict to tell it
// apart from an API error, such as a failed read.
type selfIdentityConflict string

func (e selfIdentityConflict) Error() string { return string(e) }

// IsSelfIdentityConflict reports whether err says that an existing object
// blocks the self identity, as opposed to a failed API call.
func IsSelfIdentityConflict(err error) bool {
	var c selfIdentityConflict
	return errors.As(err, &c)
}

// errForeignClusterRole is the error for a ClusterRole that k2a-token-sync did not create.
func errForeignClusterRole(name string) error {
	return selfIdentityConflict(fmt.Sprintf("clusterrole %s already exists but was not created by k2a-token-sync: "+
		"it does not have the label app.kubernetes.io/managed-by=k2a-token-sync. Bootstrap will not change it, "+
		"because that would give k2a-token-sync's permissions to whatever is bound to it. If k2a-token-sync chart "+
		"0.8.0 or 0.9.0 was installed on this cluster, the chart created it: upgrade the chart, delete clusterrole "+
		"and clusterrolebinding %s if they still exist, and run bootstrap again. Otherwise, choose a different "+
		"name with --self-serviceaccount", name, name))
}

// CheckSelfIdentity reads the ClusterRole and ClusterRoleBinding that have the
// same name as the self ServiceAccount. It returns an error if EnsureSelfIdentity
// would refuse to use them. It never writes.
//
// Bootstrap calls it before it provisions anything. EnsureSelfIdentity makes
// the same checks, but a dry run never gets that far.
//
// A refusal satisfies IsSelfIdentityConflict. Any other error means a read
// failed, for example because the credential may not read ClusterRoles. It
// reads both objects even if one read fails, so it still finds a conflict in
// the other. It reports a failed read only when it found no conflict.
//
// The ClusterRole must have the managed-by label. The binding does not need
// it. It is safe to reuse when it has the right role and no subject except the
// self ServiceAccount. 'remove' leaves a binding without the label alone.
func CheckSelfIdentity(ctx context.Context, client kubernetes.Interface, namespace, name string) error {
	_, err := inspectSelfIdentity(ctx, client, namespace, name)
	return err
}

// inspectSelfIdentity does the work of CheckSelfIdentity. It also returns the
// binding if one exists and can be used, so EnsureSelfIdentity does not have
// to read it again.
func inspectSelfIdentity(
	ctx context.Context, client kubernetes.Interface, namespace, name string,
) (*rbacv1.ClusterRoleBinding, error) {
	var roleErr, bindingErr error

	role, err := client.RbacV1().ClusterRoles().Get(ctx, name, metav1.GetOptions{})
	switch {
	case err == nil:
		if !isManaged(role.Labels) {
			return nil, errForeignClusterRole(name)
		}
	case !apierrors.IsNotFound(err):
		roleErr = fmt.Errorf("getting clusterrole %s: %w", name, err)
	}

	binding, err := client.RbacV1().ClusterRoleBindings().Get(ctx, name, metav1.GetOptions{})
	switch {
	case err == nil:
		if err := selfBindingConflict(binding, namespace, name); err != nil {
			return nil, err
		}
	case apierrors.IsNotFound(err):
		binding = nil
	default:
		binding = nil
		bindingErr = fmt.Errorf("getting clusterrolebinding %s: %w", name, err)
	}

	// Report the read error that matters most. A permission error is expected
	// with a limited credential, but a timeout or a server error is not, so it
	// must not be hidden behind one. Not using errors.Join here: IsForbidden
	// would find the permission error inside it.
	switch {
	case roleErr != nil && !apierrors.IsForbidden(roleErr):
		return binding, roleErr
	case bindingErr != nil && !apierrors.IsForbidden(bindingErr):
		return binding, bindingErr
	case roleErr != nil:
		return binding, roleErr
	default:
		return binding, bindingErr
	}
}

// selfBindingConflict returns a conflict if an existing ClusterRoleBinding
// cannot be used as the binding of the self identity. Both CheckSelfIdentity
// and EnsureSelfIdentity use it, so they give the same advice.
//
// It does not reuse the error from checkExistingBinding. That error tells the
// user to run --replace-binding, which only replaces ArgoCD's binding.
func selfBindingConflict(binding *rbacv1.ClusterRoleBinding, namespace, name string) error {
	err := checkExistingBinding(binding, name, namespace, name)
	switch {
	case err == nil:
		// Every subject of the binding gets the rules of the self ClusterRole.
		// Those rules can mint a token for the ArgoCD ServiceAccount, so no
		// other subject may be in the list.
		for _, sub := range binding.Subjects {
			if sub.Kind != rbacv1.ServiceAccountKind || sub.Name != name || sub.Namespace != namespace {
				return selfIdentityConflict(fmt.Sprintf("clusterrolebinding %s already exists and also binds %s %q. "+
					"Bootstrap will not change it, because that subject would get k2a-token-sync's permissions. "+
					"Remove the other subjects or delete the binding, or choose a different name "+
					"with --self-serviceaccount", name, sub.Kind, sub.Name))
			}
		}
		return nil
	case errors.Is(err, ErrRoleRefImmutable):
		return selfIdentityConflict(fmt.Sprintf("clusterrolebinding %s already exists but binds %q, not clusterrole %s. "+
			"Bootstrap will not change it. Delete it if it is not needed, or choose a different name "+
			"with --self-serviceaccount", name, binding.RoleRef.Name, name))
	default:
		return selfIdentityConflict(fmt.Sprintf("clusterrolebinding %s already exists but is not bound to "+
			"serviceaccount %s/%s. Bootstrap will not change it. Delete it if it is not needed, or choose a "+
			"different name with --self-serviceaccount", name, namespace, name))
	}
}

// ClusterCA reads the API server CA bundle from the kube-root-ca.crt ConfigMap.
func ClusterCA(ctx context.Context, client kubernetes.Interface, namespace string) ([]byte, error) {
	cm, err := client.CoreV1().ConfigMaps(namespace).Get(ctx, rootCAConfigMap, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("reading %s/%s: %w", namespace, rootCAConfigMap, err)
	}
	ca, ok := cm.Data[rootCAKey]
	if !ok || ca == "" {
		return nil, fmt.Errorf("configmap %s/%s has no %q entry", namespace, rootCAConfigMap, rootCAKey)
	}
	return []byte(ca), nil
}

// ProbeServingCert opens a TLS connection to the direct endpoint and reports on
// the certificate the API server presents there.
//
// This is deliberately independent of the credential path: it is the only way to
// observe what ArgoCD will actually encounter when it connects directly, and the
// only way to see the serving certificate's expiry.
func ProbeServingCert(ctx context.Context, endpoint string, ca []byte) (*ServingCert, error) {
	host, _, err := net.SplitHostPort(endpoint)
	if err != nil {
		return nil, fmt.Errorf("parsing endpoint %q: %w", endpoint, err)
	}

	// The cluster CA is the only trust anchor that means anything here: ArgoCD will
	// be handed exactly this bundle as caData, so the host's own trust store is
	// beside the point. When no bundle is supplied the pool stays empty, and the
	// handshake fails as untrusted — which is precisely the finding to report.
	roots := x509.NewCertPool()
	if len(ca) > 0 && !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("cluster CA bundle contains no usable certificates")
	}

	dialCtx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()

	dialer := &tls.Dialer{
		NetDialer: &net.Dialer{},
		Config: &tls.Config{
			RootCAs:    roots,
			ServerName: host,
			MinVersion: tls.VersionTLS12,
		},
	}
	conn, err := dialer.DialContext(dialCtx, "tcp", endpoint)

	// A refused certificate is a diagnosis, not a dead end. Go returns the chain it
	// rejected, so a certificate that is untrusted, misnamed or expired still
	// yields an expiry reading and a precise explanation — without this probe ever
	// having to accept one.
	var refused *tls.CertificateVerificationError
	var chain []*x509.Certificate
	switch {
	case err == nil:
		defer func() { _ = conn.Close() }()
		tlsConn, ok := conn.(*tls.Conn)
		if !ok {
			return nil, fmt.Errorf("unexpected connection type %T for %s", conn, endpoint)
		}
		chain = tlsConn.ConnectionState().PeerCertificates
	case errors.As(err, &refused):
		chain = refused.UnverifiedCertificates
	default:
		return nil, fmt.Errorf("TLS handshake with %s failed: %w", endpoint, err)
	}

	if len(chain) == 0 {
		return nil, fmt.Errorf("%s presented no certificates", endpoint)
	}
	leaf := chain[0]

	out := &ServingCert{
		NotAfter: leaf.NotAfter,
		Subject:  leaf.Subject.String(),
		Serial:   leaf.SerialNumber.String(),
	}
	if err == nil {
		out.TrustedByCA = true
		return out, nil
	}

	// Go's verifier stops at the first problem, and checks the hostname before it
	// builds a chain. Both answers matter to whoever has to fix the cluster, so
	// both are established here rather than inferred from one error.
	if hostErr := leaf.VerifyHostname(host); hostErr != nil {
		out.HostnameError = fmt.Errorf(
			"the API server certificate at %s carries no SAN for %q (SANs: %v); "+
				"add this name to the API server's serving certificate, "+
				"otherwise ArgoCD cannot verify this endpoint: %w",
			endpoint, host, sans(leaf), hostErr)
	}

	intermediates := x509.NewCertPool()
	for _, cert := range chain[1:] {
		intermediates.AddCert(cert)
	}
	_, verifyErr := leaf.Verify(x509.VerifyOptions{
		Roots:         roots,
		Intermediates: intermediates,
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	out.TrustedByCA = verifyErr == nil

	return out, nil
}

func sans(cert *x509.Certificate) []string {
	out := make([]string, 0, len(cert.DNSNames)+len(cert.IPAddresses))
	out = append(out, cert.DNSNames...)
	for _, ip := range cert.IPAddresses {
		out = append(out, ip.String())
	}
	return out
}
