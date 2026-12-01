package kubernetes

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestValidateKubeconfig(t *testing.T) {
	a := New()
	if err := a.Validate(context.Background(), ""); !errors.Is(err, ErrMissingKubeconfig) {
		t.Fatalf("empty kubeconfig: %v", err)
	}
	if err := a.Validate(context.Background(), "invalid"); err == nil {
		t.Fatal("expected invalid kubeconfig to be rejected")
	}
}

func TestClientRejectsUnsafeKubeconfigs(t *testing.T) {
	base := `apiVersion: v1
kind: Config
current-context: test
clusters:
- name: test
  cluster:
    server: https://example.test
users:
- name: test
  user:
    token: token
contexts:
- name: test
  context:
    cluster: test
    user: test
`
	if _, err := Client([]byte(base)); err != nil {
		t.Fatalf("valid kubeconfig: %v", err)
	}
	for name, input := range map[string]string{
		"http":         strings.Replace(base, "https://", "http://", 1),
		"insecure tls": strings.Replace(base, "server: https://example.test", "server: https://example.test\n    insecure-skip-tls-verify: true", 1),
		"CA file":      strings.Replace(base, "server: https://example.test", "server: https://example.test\n    certificate-authority: /etc/passwd", 1),
		"token file":   strings.Replace(base, "token: token", "tokenFile: /etc/passwd", 1),
		"exec":         strings.Replace(base, "token: token", "exec:\n      apiVersion: client.authentication.k8s.io/v1\n      command: /bin/sh", 1),
		"proxy":        strings.Replace(base, "server: https://example.test", "server: https://example.test\n    proxy-url: http://example.test", 1),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Client([]byte(input)); err == nil {
				t.Fatal("expected rejection")
			}
		})
	}
}
