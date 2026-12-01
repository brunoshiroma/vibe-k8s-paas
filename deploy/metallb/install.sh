#!/usr/bin/env sh
# Installs MetalLB and an address pool taken from the Docker "kind" network.
set -eu

METALLB_VERSION="${METALLB_VERSION:-v0.14.9}"
KIND_NETWORK="${KIND_NETWORK:-kind}"
DIR="$(cd "$(dirname "$0")" && pwd)"

if [ -z "${METALLB_POOL_RANGE:-}" ]; then
  subnet="$(docker network inspect "$KIND_NETWORK" \
    -f '{{range .IPAM.Config}}{{println .Subnet}}{{end}}' | grep -E '^[0-9]+\.[0-9]+\.' | head -n1)"
  [ -n "$subnet" ] || { echo "no IPv4 subnet found in docker network '$KIND_NETWORK'" >&2; exit 1; }
  prefix="$(echo "$subnet" | cut -d. -f1-2)"
  # Assumes the usual /16 kind subnet; set METALLB_POOL_RANGE to override.
  METALLB_POOL_RANGE="$prefix.255.200-$prefix.255.250"
fi
export METALLB_POOL_RANGE

kubectl apply -f "https://raw.githubusercontent.com/metallb/metallb/${METALLB_VERSION}/config/manifests/metallb-native.yaml"
kubectl -n metallb-system rollout status deployment/controller --timeout=180s
kubectl -n metallb-system rollout status daemonset/speaker --timeout=180s

echo "MetalLB pool: $METALLB_POOL_RANGE"
sed "s|\${METALLB_POOL_RANGE}|$METALLB_POOL_RANGE|" "$DIR/pool.yaml" | kubectl apply -f -
