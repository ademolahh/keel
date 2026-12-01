#!/bin/bash
set -euo pipefail

REPO_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
INFRA_DIR="$REPO_DIR/infra"
SSH_KEY="$HOME/.ssh/keel"
REMOTE_DIR="/home/ubuntu/keel/scripts"

HOST=$(terraform -chdir="$INFRA_DIR" output -raw load_test_public_dns)
LOAD_BALANCER_URL=$(terraform -chdir="$INFRA_DIR" output -raw load_balancer_url)
SSH_OPTS=(-i "$SSH_KEY" -o IdentitiesOnly=yes -o StrictHostKeyChecking=accept-new -o BatchMode=yes)

ssh "${SSH_OPTS[@]}" "ubuntu@$HOST" "mkdir -p '$REMOTE_DIR'"
scp "${SSH_OPTS[@]}" "$REPO_DIR/scripts/test.js" \
  "ubuntu@$HOST:$REMOTE_DIR/"
ssh "${SSH_OPTS[@]}" "ubuntu@$HOST" \
  ": > '$REMOTE_DIR/.env' && echo 'LOAD_BALANCER_URL=$LOAD_BALANCER_URL' >> '$REMOTE_DIR/.env'"
