#!/bin/bash
set -euo pipefail

MOUNT_POINT=/data
DEVICE=""

for i in {1..30}; do
  for candidate in /dev/xvdf /dev/sdf; do
    if [ -b "$candidate" ]; then
      DEVICE="$candidate"
      break
    fi
  done
  [ -n "$DEVICE" ] && break
  sleep 2
done

if [ -z "$DEVICE" ]; then
  echo "EBS data volume was not found" >&2
  exit 1
fi

FILESYSTEM_TYPE=$(sudo blkid -s TYPE -o value "$DEVICE" || true)
if [ -z "$FILESYSTEM_TYPE" ]; then
  sudo mkfs.ext4 "$DEVICE"
  FILESYSTEM_TYPE=ext4
fi

UUID=$(sudo blkid -s UUID -o value "$DEVICE")
if [ -z "$UUID" ]; then
  echo "Could not read filesystem UUID from $DEVICE" >&2
  exit 1
fi

sudo mkdir -p "$MOUNT_POINT"

if ! grep -q "^UUID=$UUID[[:space:]]" /etc/fstab; then
  printf 'UUID=%s %s %s defaults,nofail 0 2\n' "$UUID" "$MOUNT_POINT" "$FILESYSTEM_TYPE" | sudo tee -a /etc/fstab >/dev/null
fi

if ! mountpoint -q "$MOUNT_POINT"; then
  sudo mount "$MOUNT_POINT"
fi

findmnt --mountpoint "$MOUNT_POINT"
