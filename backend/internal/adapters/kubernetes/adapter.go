package kubernetes

import "context"

type Adapter struct{}

func New() *Adapter { return &Adapter{} }

func (a *Adapter) Validate(_ context.Context, kubeconfig string) error {
	if kubeconfig == "" {
		return ErrMissingKubeconfig
	}
	_, err := Client([]byte(kubeconfig))
	return err
}

var ErrMissingKubeconfig = &AdapterError{Message: "kubeconfig is required"}

type AdapterError struct{ Message string }

func (e *AdapterError) Error() string { return e.Message }
