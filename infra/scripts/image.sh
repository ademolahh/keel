#!/bin/sh

docker build --platform linux/amd64 -t keel:v0 "$(cd "$(dirname "$0")/../.." && pwd)"

REGION=us-east-1
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
REGISTRY_URI="${ACCOUNT_ID}".dkr.ecr."${REGION}".amazonaws.com

aws ecr get-login-password --region ${REGION} | docker login --username AWS --password-stdin \
    "${REGISTRY_URI}"

docker tag keel:v0 "${REGISTRY_URI}"/keel

docker push "${REGISTRY_URI}"/keel
