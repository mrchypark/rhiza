#!/bin/sh
# Throwaway local registry:2 for Kind CI scripts so locally built images get
# genuine @sha256: registry manifest digests required by guarded recovery profiles.

managed_local_registry_start() {
  mlr_name=$1
  mlr_port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')
  docker rm -f "$mlr_name" >/dev/null 2>&1 || :
  docker run -d --rm -p "127.0.0.1:${mlr_port}:5000" --name "$mlr_name" registry:2 >/dev/null
  mlr_deadline=$(($(date +%s)+20))
  until curl -fsS "http://127.0.0.1:${mlr_port}/v2/" >/dev/null 2>&1; do
    [ "$(date +%s)" -lt "$mlr_deadline" ] || { echo "local registry failed to start" >&2; return 1; }
    sleep 1
  done
  printf '%s\n' "$mlr_port"
}

managed_local_registry_connect() {
  mlr_name=$1 mlr_port=$2 mlr_cluster=$3
  docker network connect kind "$mlr_name" >/dev/null 2>&1 || :
  for mlr_node in $(kind get nodes --name "$mlr_cluster"); do
    docker exec "$mlr_node" sh -c "
      mkdir -p '/etc/containerd/certs.d/localhost:${mlr_port}' &&
      cat > '/etc/containerd/certs.d/localhost:${mlr_port}/hosts.toml' <<EOF
server = \"http://${mlr_name}:5000\"

[host.\"http://${mlr_name}:5000\"]
  capabilities = [\"pull\", \"resolve\"]
EOF
    "
  done
}

managed_local_registry_push() {
  mlr_src=$1 mlr_port=$2 mlr_repo=$3
  mlr_target="localhost:${mlr_port}/${mlr_repo}:ci"
  docker tag "$mlr_src" "$mlr_target"
  docker push "$mlr_target" >/dev/null
  mlr_digest=$(docker image inspect "$mlr_target" --format '{{range .RepoDigests}}{{println .}}{{end}}' | grep -E "^localhost:${mlr_port}/${mlr_repo}@sha256:[0-9a-f]{64}$" | head -n 1)
  [ -n "$mlr_digest" ] || { echo "missing pushed registry digest for $mlr_target" >&2; return 1; }
  printf '%s\n' "$mlr_digest"
}

managed_local_registry_cleanup() {
  mlr_name=$1
  [ -n "$mlr_name" ] || return 0
  docker rm -f "$mlr_name" >/dev/null 2>&1 || :
}
