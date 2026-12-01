package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const (
	defaultStatusInterval = 30 * time.Second
	minStatusInterval     = 5 * time.Second
	maxStatusInterval     = time.Hour
)

type nodeSummary struct {
	Total int `json:"total"`
	Ready int `json:"ready"`
}

type clusterStatus struct {
	State                  string       `json:"state"`
	Nodes                  *nodeSummary `json:"nodes,omitempty"`
	LatencyMs              int64        `json:"latencyMs"`
	CheckedAt              time.Time    `json:"checkedAt"`
	RefreshIntervalSeconds int          `json:"refreshIntervalSeconds"`
	Error                  string       `json:"error,omitempty"`
}

// statusIntervalFromEnv reads CLUSTER_STATUS_REFRESH_SECONDS, the interval clients
// are told to use when polling cluster status.
func statusIntervalFromEnv() (time.Duration, error) {
	raw := os.Getenv("CLUSTER_STATUS_REFRESH_SECONDS")
	if raw == "" {
		return defaultStatusInterval, nil
	}
	seconds, err := strconv.Atoi(raw)
	interval := time.Duration(seconds) * time.Second
	if err != nil || interval < minStatusInterval || interval > maxStatusInterval {
		return 0, fmt.Errorf("CLUSTER_STATUS_REFRESH_SECONDS must be an integer between %d and %d",
			int(minStatusInterval.Seconds()), int(maxStatusInterval.Seconds()))
	}
	return interval, nil
}

// clusterStatus reports reachability with HTTP 200 even when the cluster is
// offline, so that polling clients can tell "offline" from a failed API call.
func (a *controlAPI) clusterStatus(w http.ResponseWriter, r *http.Request, who identity) {
	if !a.allowed(w, r, who, false) {
		return
	}
	client, ok := a.kubernetesClient(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	status := checkCluster(ctx, client)
	if status.State == "offline" {
		log.Printf("kubernetes status check failed: correlation_id=%s", correlationID(r))
	}
	status.RefreshIntervalSeconds = int(a.statusEvery.Seconds())
	writeJSON(w, http.StatusOK, status)
}

func checkCluster(ctx context.Context, client kubernetes.Interface) clusterStatus {
	start := time.Now()
	nodes, err := client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	status := clusterStatus{State: "online", LatencyMs: time.Since(start).Milliseconds(), CheckedAt: time.Now().UTC()}
	switch {
	case apierrors.IsForbidden(err):
		// The API server answered; the credentials just cannot list nodes.
	case err != nil:
		status.State = "offline"
		status.Error = kubernetesErrorDetail(err)
	default:
		summary := &nodeSummary{Total: len(nodes.Items)}
		for _, node := range nodes.Items {
			if nodeReady(node) {
				summary.Ready++
			}
		}
		status.Nodes = summary
		if summary.Ready < summary.Total {
			status.State = "degraded"
		}
	}
	return status
}

func nodeReady(node corev1.Node) bool {
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}
