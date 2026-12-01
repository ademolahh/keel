#!/bin/bash
set -euo pipefail

REPO_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
INFRA_DIR="$REPO_DIR/infra"
SSH_KEY="$HOME/.ssh/keel"
REMOTE_DIR="/home/ubuntu/keel"

if [ ! -f "$SSH_KEY" ]; then
  echo "SSH key not found: $SSH_KEY" >&2
  exit 1
fi

NODE_DNS_JSON=$(terraform -chdir="$INFRA_DIR" output -json node_public_dns)
NODE_DNS=$(jq -r '.[]' <<< "$NODE_DNS_JSON")
if [ -z "$NODE_DNS" ]; then
  echo "No node DNS names found in Terraform output" >&2
  exit 1
fi

PEERS=$(jq -r 'to_entries | map("\(.key + 1)=\(.value):7000:8080") | join(",")' <<< "$NODE_DNS_JSON")
REGION=us-east-1
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
REGISTRY_URI="${ACCOUNT_ID}.dkr.ecr.${REGION}.amazonaws.com"
IMAGE_URI="${REGISTRY_URI}/keel"

# accept-new: parallel jobs have no terminal, so a host key prompt would fail them
SSH_OPTS=(-i "$SSH_KEY" -o IdentitiesOnly=yes -o StrictHostKeyChecking=accept-new -o BatchMode=yes)

deploy_node() {
  local NODE_ID="$1"
  local HOST="$2"

  echo "Copying Compose file to $HOST"
  ssh "${SSH_OPTS[@]}" "ubuntu@$HOST" "mkdir -p '$REMOTE_DIR'" || return
  rsync -az \
    -e "ssh ${SSH_OPTS[*]}" \
    "$REPO_DIR/docker-compose.node.yml" "ubuntu@$HOST:$REMOTE_DIR/" || return

  printf 'ID=%s\nPEERS=%s\nIMAGE=%s\n' "$NODE_ID" "$PEERS" "$IMAGE_URI" | \
    ssh "${SSH_OPTS[@]}" "ubuntu@$HOST" "cat > '$REMOTE_DIR/.env'" || return

  echo "Mounting EBS on $HOST"
  ssh "${SSH_OPTS[@]}" "ubuntu@$HOST" "bash -s" \
    < "$INFRA_DIR/scripts/mount-ebs.sh" || return

  echo "Logging in to ECR on $HOST"
  aws ecr get-login-password --region "$REGION" | ssh "${SSH_OPTS[@]}" "ubuntu@$HOST" \
    "docker login --username AWS --password-stdin '$REGISTRY_URI'" || return

  echo "Starting Raft on $HOST"
  ssh "${SSH_OPTS[@]}" "ubuntu@$HOST" \
    "cd '$REMOTE_DIR' && docker compose -f docker-compose.node.yml up -d"
}

# tag every line, including rsync and image pull output, with its node ID
prefix() {
  awk -v p="[$1] " '{ print p $0; fflush() }'
}

NODE_ID=0
PIDS=()
HOSTS=()

while IFS= read -r HOST; do
  NODE_ID=$((NODE_ID + 1))
  { deploy_node "$NODE_ID" "$HOST" 2>&1 | prefix "$NODE_ID"; } &
  PIDS+=("$!")
  HOSTS+=("$HOST")
done <<< "$NODE_DNS"

FAILED=0
for i in "${!PIDS[@]}"; do
  if wait "${PIDS[$i]}"; then
    echo "Deployed ${HOSTS[$i]}"
  else
    echo "Deployment failed on ${HOSTS[$i]}" >&2
    FAILED=1
  fi
done

exit "$FAILED"
