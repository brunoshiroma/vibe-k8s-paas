package kubernetes

import (
	"errors"
	"net/url"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// Client accepts only self-contained credentials; kubeconfig plugins and file
// references would otherwise execute code or read files on the API server.
func Client(kubeconfig []byte) (*kubernetes.Clientset, error) {
	config, err := restConfig(kubeconfig)
	if err != nil {
		return nil, err
	}
	return kubernetes.NewForConfig(config)
}

func DynamicClient(kubeconfig []byte) (dynamic.Interface, error) {
	config, err := restConfig(kubeconfig)
	if err != nil {
		return nil, err
	}
	return dynamic.NewForConfig(config)
}

func restConfig(kubeconfig []byte) (*rest.Config, error) {
	config, err := clientcmd.Load(kubeconfig)
	if err != nil {
		return nil, errors.New("invalid kubeconfig")
	}
	if config.CurrentContext == "" || config.Contexts[config.CurrentContext] == nil {
		return nil, errors.New("kubeconfig must have a current context")
	}
	for _, cluster := range config.Clusters {
		if cluster == nil {
			return nil, errors.New("invalid cluster configuration")
		}
		u, err := url.Parse(cluster.Server)
		if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || cluster.InsecureSkipTLSVerify || cluster.CertificateAuthority != "" || cluster.ProxyURL != "" {
			return nil, errors.New("cluster must use HTTPS and inline certificate authority data")
		}
	}
	for _, auth := range config.AuthInfos {
		if auth == nil {
			return nil, errors.New("invalid user configuration")
		}
		if auth.Exec != nil || auth.AuthProvider != nil || auth.TokenFile != "" || auth.ClientCertificate != "" || auth.ClientKey != "" ||
			auth.Impersonate != "" || len(auth.ImpersonateGroups) != 0 || len(auth.ImpersonateUserExtra) != 0 {
			return nil, errors.New("kubeconfig contains unsupported credential sources")
		}
	}
	restConfig, err := clientcmd.NewDefaultClientConfig(*config, &clientcmd.ConfigOverrides{}).ClientConfig()
	if err != nil {
		return nil, errors.New("invalid kubeconfig context or credentials")
	}
	return restConfig, nil
}
