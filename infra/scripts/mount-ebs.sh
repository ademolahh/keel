#!/bin/bash
set -euo pipefail

MOUNT_POINT=/data
DEVICE=""

ROOT_SOURCE=$(findmnt -no SOURCE /)
ROOT_PARENT=$(lsblk -no PKNAME "$ROOT_SOURCE" | head -n1)
if [ -n "$ROOT_PARENT" ]; then
  ROOT_DISK=/dev/$ROOT_PARENT
else
  ROOT_DISK=$(readlink -f "$ROOT_SOURCE")
fi

find_device() {

  for candidate in /dev/xvdf /dev/sdf; do
    if [ -b "$candidate" ]; then
      echo "$candidate"
      return
    fi
  done

  for link in /dev/disk/by-id/nvme-Amazon_Elastic_Block_Store_*; do
    [ -e "$link" ] || continue
    [[ "$link" == *-part* ]] && continue

    local disk
    disk=$(readlink -f "$link")
    if [ -b "$disk" ] && [ "$disk" != "$ROOT_DISK" ]; then
      echo "$disk"
      return
    fi
  done

  return 0
}

for i in {1..30}; do
  DEVICE=$(find_device)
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
