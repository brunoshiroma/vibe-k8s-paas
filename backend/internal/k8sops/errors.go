package k8sops

import (
	"context"
	"crypto/x509"
	"errors"
	"net"
	"syscall"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// DescribeError returns a sanitized, user-facing reason for a failed job. It
// never includes upstream error text, which may contain cluster addresses.
func DescribeError(err error) string {
	var dnsErr *net.DNSError
	var unknownCA x509.UnknownAuthorityError
	var hostname x509.HostnameError
	var invalidCert x509.CertificateInvalidError
	var netErr net.Error
	switch {
	case errors.Is(err, ErrInvalidRoute), errors.Is(err, ErrInvalidDeployment), errors.Is(err, ErrUnsupportedDeployment):
		return err.Error()
	case apierrors.IsAlreadyExists(err), apierrors.IsConflict(err):
		return "A resource already exists or changed; refresh and check the existing resources"
	case apierrors.IsNotFound(err):
		return "Kubernetes resource not found; check the namespace, deployment and Gateway API installation"
	case apierrors.IsForbidden(err):
		return "Kubernetes denied access; check the kubeconfig's RBAC permissions"
	case apierrors.IsUnauthorized(err):
		return "Kubernetes rejected the kubeconfig credentials"
	case apierrors.IsInvalid(err), apierrors.IsBadRequest(err):
		return "Kubernetes rejected the configuration"
	case errors.As(err, &unknownCA), errors.As(err, &hostname), errors.As(err, &invalidCert):
		return "Kubernetes TLS certificate verification failed; check the server address and certificate authority"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "Kubernetes connection refused; verify that the server address is reachable from the worker"
	case errors.As(err, &dnsErr):
		return "Kubernetes server name could not be resolved from the worker"
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout():
		return "Kubernetes request timed out; check cluster connectivity"
	default:
		return "Unable to complete the Kubernetes request; check cluster connectivity and Kubernetes permissions"
	}
}
