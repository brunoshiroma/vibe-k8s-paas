package main

import (
	"context"
	"log"
	"net/http"
	"time"

	"github.com/vibe-k8s-paas/backend/internal/jobs"
	"github.com/vibe-k8s-paas/backend/internal/k8sops"
	"k8s.io/apimachinery/pkg/api/validation"
)

func (a *controlAPI) listRoutes(w http.ResponseWriter, r *http.Request, who identity) {
	if !a.allowed(w, r, who, false) {
		return
	}
	namespace := r.URL.Query().Get("namespace")
	if namespace != "" && len(validation.ValidateNamespaceName(namespace, false)) != 0 {
		writeProblem(w, r, http.StatusBadRequest, "Invalid namespace", "Namespace must be a Kubernetes namespace name")
		return
	}
	config, ok := a.clusterConfig(w, r)
	if !ok {
		return
	}
	dyn, err := a.dynamicClient(config)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	items, err := k8sops.ListRoutes(ctx, dyn, a.gateway, namespace)
	if err != nil {
		log.Printf("kubernetes route list failed: correlation_id=%s error_type=%T", correlationID(r), err)
		writeProblem(w, r, http.StatusBadGateway, "Kubernetes request failed", kubernetesErrorDetail(err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"items": items})
}

func (a *controlAPI) createRoute(w http.ResponseWriter, r *http.Request, who identity) {
	a.saveRoute(w, r, who, false)
}

func (a *controlAPI) updateRoute(w http.ResponseWriter, r *http.Request, who identity) {
	a.saveRoute(w, r, who, true)
}

func (a *controlAPI) saveRoute(w http.ResponseWriter, r *http.Request, who identity, update bool) {
	if !a.allowedRole(w, r, who, "write") {
		return
	}
	var input k8sops.RouteInput
	if !decode(w, r, &input) {
		return
	}
	if update {
		if input.Name != r.PathValue("route") || input.Namespace != r.PathValue("namespace") {
			writeProblem(w, r, http.StatusBadRequest, "Invalid route", "Name and namespace must match the URL")
			return
		}
	}
	if err := input.Validate(); err != nil {
		writeProblem(w, r, http.StatusBadRequest, "Invalid route", err.Error())
		return
	}
	payload, err := jobs.Marshal(input)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	jobType := jobs.TypeRouteCreate
	if update {
		jobType = jobs.TypeRouteUpdate
	}
	a.enqueue(w, r, who, jobType, payload)
}

func (a *controlAPI) deleteRoute(w http.ResponseWriter, r *http.Request, who identity) {
	if !a.allowedRole(w, r, who, "write") {
		return
	}
	namespace, name := r.PathValue("namespace"), r.PathValue("route")
	if err := k8sops.ValidateRouteReference(namespace, name); err != nil {
		writeProblem(w, r, http.StatusBadRequest, "Invalid route", err.Error())
		return
	}
	payload, err := jobs.Marshal(jobs.RouteDelete{Name: name, Namespace: namespace})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	a.enqueue(w, r, who, jobs.TypeRouteDelete, payload)
}
