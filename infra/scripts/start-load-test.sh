#!/bin/bash
set -euo pipefail

apt-get update
apt-get install -y ca-certificates curl gnupg

curl -fsSL https://dl.k6.io/key.gpg | gpg --batch --yes --dearmor -o /usr/share/keyrings/k6-archive-keyring.gpg
printf '%s\n' 'deb [signed-by=/usr/share/keyrings/k6-archive-keyring.gpg] https://dl.k6.io/deb stable main' > /etc/apt/sources.list.d/k6.list

apt-get update
apt-get install -y k6
k6 version
