package gateway

import "context"

type RouteRequest struct {
	Namespace, GatewayName, Hostname, ServiceName string
	ServicePort                                   int32
}

func ValidateRoute(_ context.Context, req RouteRequest) error {
	if req.Namespace == "" || req.Hostname == "" || req.ServiceName == "" || req.ServicePort <= 0 {
		return errInvalidRoute
	}
	return nil
}

var errInvalidRoute = &validationError{}

type validationError struct{}

func (*validationError) Error() string { return "hostname, namespace, service and port are required" }
