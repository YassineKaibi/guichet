#!/usr/bin/env bash
# Create or destroy the 7 local guichet VMs on KVM with libvirt (D-035, D-116).
#
#   infra/local/vms.sh create    network, pool, image, 7 VMs, then wait for SSH
#   infra/local/vms.sh destroy   remove the 7 VMs, their disks, the network and
#                                the pool; the downloaded image stays in the cache
#
# Runs as the normal user against qemu:///system. Reads the team public key
# from ~/.ssh/id_ed25519.pub (D-050), or from GUICHET_SSH_PUBKEY.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export LIBVIRT_DEFAULT_URI=qemu:///system

NETWORK=guichet
POOL=guichet
POOL_DIR=/var/lib/libvirt/images/guichet
IMAGE_URL=https://cloud.debian.org/images/cloud/trixie/latest
IMAGE_NAME=debian-13-genericcloud-amd64.qcow2
CACHE_DIR="${XDG_CACHE_HOME:-$HOME/.cache}/guichet"
PUBKEY_FILE="${GUICHET_SSH_PUBKEY:-$HOME/.ssh/id_ed25519.pub}"
KNOWN_HOSTS="$HOME/.ssh/guichet_known_hosts"
SSH_CONFIG="$HERE/ssh_config"

# name address vcpus memory(MiB), from D-036 and D-038
VMS=(
  "proxy   10.20.0.10 1 1024"
  "app1    10.20.0.21 1 1024"
  "app2    10.20.0.22 1 1024"
  "broker  10.20.0.30 2 2048"
  "worker1 10.20.0.41 1 1024"
  "worker2 10.20.0.42 1 1024"
  "base    10.20.0.50 1 1024"
)

log() { printf '%s %s\n' "$(date -u +%H:%M:%SZ)" "$*"; }

mac_for() { # 52:54:00:20:00:<last octet in hex>
  printf '52:54:00:20:00:%02x' "${1##*.}"
}

fetch_image() {
  mkdir -p "$CACHE_DIR"
  local image="$CACHE_DIR/$IMAGE_NAME"
  curl -fsSL -o "$CACHE_DIR/SHA512SUMS" "$IMAGE_URL/SHA512SUMS"
  if [[ -f "$image" ]] && (cd "$CACHE_DIR" && grep " $IMAGE_NAME\$" SHA512SUMS | sha512sum -c --status); then
    log "image in cache: $image"
    return
  fi
  log "downloading $IMAGE_NAME"
  curl -fL -o "$image.part" "$IMAGE_URL/$IMAGE_NAME"
  mv "$image.part" "$image"
  (cd "$CACHE_DIR" && grep " $IMAGE_NAME\$" SHA512SUMS | sha512sum -c) || {
    rm -f "$image"
    echo "checksum of $IMAGE_NAME does not match SHA512SUMS" >&2
    exit 1
  }
}

ensure_network() {
  if ! virsh net-info "$NETWORK" >/dev/null 2>&1; then
    log "defining network $NETWORK"
    virsh net-define "$HERE/network.xml" >/dev/null
  fi
  virsh net-autostart "$NETWORK" >/dev/null
  if [[ "$(virsh net-info "$NETWORK" | awk '/^Active:/ {print $2}')" != yes ]]; then
    virsh net-start "$NETWORK" >/dev/null
  fi
}

ensure_pool() {
  if ! virsh pool-info "$POOL" >/dev/null 2>&1; then
    log "defining storage pool $POOL in $POOL_DIR"
    virsh pool-define-as "$POOL" dir --target "$POOL_DIR" >/dev/null
    virsh pool-build "$POOL" >/dev/null
  fi
  virsh pool-autostart "$POOL" >/dev/null
  if [[ "$(virsh pool-info "$POOL" | awk '/^State:/ {print $2}')" != running ]]; then
    virsh pool-start "$POOL" >/dev/null
  fi
  if ! virsh vol-info --pool "$POOL" "$IMAGE_NAME" >/dev/null 2>&1; then
    log "uploading $IMAGE_NAME into pool $POOL"
    local size
    size="$(stat -c %s "$CACHE_DIR/$IMAGE_NAME")"
    virsh vol-create-as "$POOL" "$IMAGE_NAME" "$size" --format raw >/dev/null
    virsh vol-upload --pool "$POOL" "$IMAGE_NAME" "$CACHE_DIR/$IMAGE_NAME"
    virsh pool-refresh "$POOL" >/dev/null
  fi
}

render() { # template name address mac pubkey
  sed -e "s|@NAME@|$2|g" -e "s|@ADDRESS@|$3|g" -e "s|@MAC@|$4|g" -e "s|@PUBKEY@|$5|g" "$1"
}

create_vm() {
  local name="$1" address="$2" vcpus="$3" memory="$4"
  local domain="guichet-$name" disk="guichet-$name.qcow2" mac pubkey seed
  if virsh dominfo "$domain" >/dev/null 2>&1; then
    log "$domain exists, left as is"
    return
  fi
  mac="$(mac_for "$address")"
  pubkey="$(cat "$PUBKEY_FILE")"
  seed="$(mktemp -d)"
  render "$HERE/cloud-init/user-data" "$name" "$address" "$mac" "$pubkey" >"$seed/user-data"
  render "$HERE/cloud-init/meta-data" "$name" "$address" "$mac" "$pubkey" >"$seed/meta-data"
  render "$HERE/cloud-init/network-config" "$name" "$address" "$mac" "$pubkey" >"$seed/network-config"
  # a disk without its domain is left over from an interrupted run
  virsh vol-delete --pool "$POOL" "$disk" >/dev/null 2>&1 || true
  virsh vol-create-as "$POOL" "$disk" 10G --format qcow2 \
    --backing-vol "$IMAGE_NAME" --backing-vol-format qcow2 >/dev/null
  log "creating $domain ($address, $vcpus vCPU, $memory MiB)"
  virt-install --quiet --name "$domain" --memory "$memory" --vcpus "$vcpus" \
    --osinfo debian13 --import \
    --disk "vol=$POOL/$disk,bus=virtio" \
    --network "network=$NETWORK,mac=$mac,model=virtio" \
    --cloud-init "user-data=$seed/user-data,meta-data=$seed/meta-data,network-config=$seed/network-config" \
    --graphics none --console pty,target_type=serial \
    --autostart --noautoconsole
  rm -rf "$seed"
}

wait_ssh() {
  local name="$1" deadline=$((SECONDS + 300))
  until ssh -F "$SSH_CONFIG" -o BatchMode=yes -o ConnectTimeout=5 "$name" \
    cloud-init status --wait >/dev/null 2>&1; do
    if ((SECONDS > deadline)); then
      echo "$name does not answer on SSH after 300 s" >&2
      exit 1
    fi
    sleep 5
  done
  log "$name answers on SSH, cloud-init done"
}

# virt-install runs the first boot with on_reboot=destroy, so the first reboot
# of a VM would leave it shut off. One shutdown and start puts every VM on its
# final definition (on_reboot=restart, no seed ISO).
leave_first_boot() {
  local domain deadline
  for vm in "${VMS[@]}"; do
    domain="guichet-${vm%% *}"
    if [[ "$(virsh domstate "$domain")" == running ]]; then
      virsh shutdown "$domain" >/dev/null
    fi
  done
  for vm in "${VMS[@]}"; do
    domain="guichet-${vm%% *}"
    deadline=$((SECONDS + 120))
    until [[ "$(virsh domstate "$domain")" == "shut off" ]]; do
      ((SECONDS > deadline)) && { echo "$domain did not shut down" >&2; exit 1; }
      sleep 2
    done
    virsh start "$domain" >/dev/null
  done
  log "first boot done, VMs restarted on their final definition"
}

create() {
  [[ -r "$PUBKEY_FILE" ]] || { echo "public key $PUBKEY_FILE not found" >&2; exit 1; }
  fetch_image
  ensure_network
  ensure_pool
  for vm in "${VMS[@]}"; do
    # shellcheck disable=SC2086
    create_vm $vm
  done
  for vm in "${VMS[@]}"; do
    wait_ssh "${vm%% *}"
  done
  leave_first_boot
  for vm in "${VMS[@]}"; do
    wait_ssh "${vm%% *}"
  done
  log "7 VMs ready. Configure them with: cd infra/ansible && ansible-playbook site.yml"
}

destroy() {
  for vm in "${VMS[@]}"; do
    local domain="guichet-${vm%% *}"
    if virsh dominfo "$domain" >/dev/null 2>&1; then
      log "removing $domain"
      virsh destroy "$domain" >/dev/null 2>&1 || true
      virsh undefine "$domain" --remove-all-storage --nvram >/dev/null 2>&1 \
        || virsh undefine "$domain" --remove-all-storage >/dev/null
    fi
  done
  if virsh pool-info "$POOL" >/dev/null 2>&1; then
    log "removing storage pool $POOL"
    virsh pool-refresh "$POOL" >/dev/null 2>&1 || true
    for vol in $(virsh vol-list --pool "$POOL" | awk 'NR > 2 && $1 {print $1}'); do
      virsh vol-delete --pool "$POOL" "$vol" >/dev/null
    done
    virsh pool-destroy "$POOL" >/dev/null 2>&1 || true
    virsh pool-delete "$POOL" >/dev/null 2>&1 || true
    virsh pool-undefine "$POOL" >/dev/null
  fi
  if virsh net-info "$NETWORK" >/dev/null 2>&1; then
    log "removing network $NETWORK"
    virsh net-destroy "$NETWORK" >/dev/null 2>&1 || true
    virsh net-undefine "$NETWORK" >/dev/null
  fi
  rm -f "$KNOWN_HOSTS"
  log "done. The image stays in $CACHE_DIR"
}

case "${1:-}" in
  create) create ;;
  destroy) destroy ;;
  *) echo "usage: $0 create|destroy" >&2; exit 2 ;;
esac
