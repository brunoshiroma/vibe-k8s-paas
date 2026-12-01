package usecases

import "context"

type HealthService struct{}

func (h *HealthService) Status(context.Context) map[string]string {
	return map[string]string{"controlPlane": "ok"}
}
