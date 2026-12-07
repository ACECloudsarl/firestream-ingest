#!/usr/bin/env bash
set -Eeuo pipefail

# Match archive traffic by Storage Box destination and playback by CDN peer.
# Use --playback for shared playback bandwidth, a number for the legacy cap,
# and 0 to restore the kernel's default queue.

readonly LINK_MBIT=1000
readonly TC_HANDLE='1:'
readonly STORAGE_CLASS='1:10'
readonly OTHER_CLASS='1:20'
readonly PLAYBACK_MBIT=970
readonly -a CDN_IPS=(195.154.239.117 64.31.4.11 64.31.4.25 64.31.4.134)
readonly SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"

die() {
  echo "limitPort: $*" >&2
  exit 1
}

[[ ${EUID} -eq 0 ]] || die 'run this script as root'
[[ $# -eq 1 ]] || die 'usage: ./limitPort.sh <--playback|--refresh|Mbit/s|0>'
readonly INTERFACE="${LIMIT_PORT_INTERFACE:-$(ip -o route show default | awk 'NR == 1 { print $5 }')}"
[[ -n ${INTERFACE} ]] || die 'could not detect the default network interface'
readonly STATE_FILE="/run/firestream-limit-port-${INTERFACE}.state"

for binary in ip tc getent awk sort flock; do
  command -v "${binary}" >/dev/null 2>&1 || die "required command is missing: ${binary}"
done

exec 9>"/run/firestream-limit-port-${INTERFACE}.lock"
flock -w 15 9 || die 'another limiter operation is in progress'

previous_mode=''
if [[ -f ${STATE_FILE} ]]; then
  previous_mode="$(awk -F= '$1 == "mode" { print $2 }' "${STATE_FILE}")"
  previous_mode="${previous_mode:-legacy}"
fi
if [[ $1 == --refresh ]]; then
  [[ -f ${STATE_FILE} ]] || exit 0
  if [[ ${previous_mode} == playback ]]; then
    set -- --playback
  else
    set -- "$(awk -F= '$1 == "limit_mbit" { print $2 }' "${STATE_FILE}")"
  fi
fi
if [[ $1 == --playback ]]; then
  readonly MODE=playback LIMIT_MBIT=${PLAYBACK_MBIT}
else
  [[ $1 =~ ^[0-9]{1,3}$ ]] || die 'limit must be a whole number in Mbit/s'
  readonly MODE=legacy LIMIT_MBIT=$((10#$1))
fi

disable_limit() {
  if [[ -f ${STATE_FILE} ]] && tc qdisc show dev "${INTERFACE}" | grep -q "qdisc htb ${TC_HANDLE}"; then
    tc qdisc del dev "${INTERFACE}" root
    rm -f -- "${STATE_FILE}"
    echo "limitPort: disabled on ${INTERFACE}; the kernel default queue is restored"
  elif [[ -f ${STATE_FILE} ]]; then
    rm -f -- "${STATE_FILE}"
    echo "limitPort: limiter state was stale; no qdisc was removed"
  else
    echo "limitPort: no limiter installed by this script on ${INTERFACE}"
  fi
}

if (( LIMIT_MBIT == 0 )); then
  disable_limit
  exit 0
fi
[[ -z ${previous_mode} || ${previous_mode} == "${MODE}" ]] \
  || die 'disable the current policy with 0 before switching modes'

root_qdisc="$(tc qdisc show dev "${INTERFACE}")"
if [[ -z ${previous_mode} && ${root_qdisc} == *"qdisc htb ${TC_HANDLE} root"* ]]; then
  die 'an unmanaged HTB queue is already installed'
fi

storage_ipv4=()
storage_ipv6=()
hosts_output=$(node "${SCRIPT_DIR}/scripts/cold-storage-hosts.js") || die 'cannot load active Storage Boxes; existing rules retained'
mapfile -t STORAGE_HOSTS <<< "${hosts_output}"
for host in "${STORAGE_HOSTS[@]}"; do
  [[ ${host} =~ ^[A-Za-z0-9.-]+$ ]] || die 'invalid Storage Box hostname'
  before=$(( ${#storage_ipv4[@]} + ${#storage_ipv6[@]} ))
  while IFS= read -r address; do
    [[ -n ${address} ]] && storage_ipv4+=("${address}")
  done < <(getent ahostsv4 "${host}" | awk '$2 == "STREAM" { print $1 }' | sort -u)
  while IFS= read -r address; do
    [[ -n ${address} ]] && storage_ipv6+=("${address}")
  done < <(getent ahostsv6 "${host}" | awk '$2 == "STREAM" { print $1 }' | sort -u)
  (( ${#storage_ipv4[@]} + ${#storage_ipv6[@]} > before )) || die "${host} did not resolve; existing rules retained"
done
(( ${#storage_ipv4[@]} + ${#storage_ipv6[@]} > 0 )) \
  || die 'none of the Storage Box hostnames resolved'

mapfile -t storage_ipv4 < <(printf '%s\n' "${storage_ipv4[@]}" | awk 'NF' | sort -u)
mapfile -t storage_ipv6 < <(printf '%s\n' "${storage_ipv6[@]}" | awk 'NF' | sort -u)
new_state=$(printf 'interface=%s\nmode=%s\nlimit_mbit=%s\nstorage_ipv4=%s\nstorage_ipv6=%s\n' \
  "${INTERFACE}" "${MODE}" "${LIMIT_MBIT}" "${storage_ipv4[*]}" "${storage_ipv6[*]}")
if [[ -f ${STATE_FILE} ]] && [[ $(<"${STATE_FILE}") == "${new_state}" && ${root_qdisc} == *"qdisc htb ${TC_HANDLE} root"* ]]; then
  exit 0
fi
installed=false
rollback() {
  if [[ ${installed} == true ]]; then
    tc qdisc del dev "${INTERFACE}" root 2>/dev/null || true
    rm -f -- "${STATE_FILE}"
  fi
}
trap rollback ERR

if [[ ${root_qdisc} != *"qdisc htb ${TC_HANDLE} root"* ]]; then
  [[ ${root_qdisc} == *"qdisc mq 0: root"* || ${root_qdisc} == *"qdisc noqueue 0: root"* || ${root_qdisc} == *"qdisc fq_codel 0: root"* ]] \
    || die 'an unmanaged root queue is already installed'
  tc qdisc replace dev "${INTERFACE}" root handle "${TC_HANDLE}" htb default 20 r2q 1000
  installed=true
fi

set_class() {
  local class=$1 rate=$2 ceiling=$3 priority=$4 handle=${1#1:}:
  tc class replace dev "${INTERFACE}" parent 1:1 classid "${class}" \
    htb rate "${rate}mbit" ceil "${ceiling}mbit" prio "${priority}" burst 128kb cburst 128kb
  if ! tc qdisc show dev "${INTERFACE}" | grep -q "qdisc fq_codel ${handle}"; then
    tc qdisc add dev "${INTERFACE}" parent "${class}" handle "${handle}" fq_codel
  fi
}

if [[ ${MODE} == playback ]]; then
  ceiling=${PLAYBACK_MBIT}
else
  ceiling=${LINK_MBIT}
fi
tc class replace dev "${INTERFACE}" parent "${TC_HANDLE}" classid 1:1 \
  htb rate "${ceiling}mbit" ceil "${ceiling}mbit" burst 128kb cburst 128kb

# Rebuild destination filters only after resolving all boxes and preparing classes.
if [[ ${MODE} == playback ]]; then
  set_class "${STORAGE_CLASS}" 30 "${ceiling}" 2
  set_class "${OTHER_CLASS}" 140 "${ceiling}" 1
  for index in "${!CDN_IPS[@]}"; do
    set_class "1:3${index}" 200 "${ceiling}" 0
  done
else
  set_class "${STORAGE_CLASS}" "$((LINK_MBIT - LIMIT_MBIT))" "${ceiling}" 0
  set_class "${OTHER_CLASS}" "${LIMIT_MBIT}" "${LIMIT_MBIT}" 1
fi
set_filters() {
  local -n ipv4=$1 ipv6=$2
  local filter_priority=10 address index
  tc filter del dev "${INTERFACE}" parent "${TC_HANDLE}" || return
  if [[ ${MODE} == playback ]]; then
    for index in "${!CDN_IPS[@]}"; do
      tc filter add dev "${INTERFACE}" protocol ip parent "${TC_HANDLE}" \
        pref "${filter_priority}" u32 match ip dst "${CDN_IPS[index]}/32" flowid "1:3${index}" || return
      filter_priority=$((filter_priority + 1))
    done
  fi
  for address in "${ipv4[@]}"; do
    tc filter add dev "${INTERFACE}" protocol ip parent "${TC_HANDLE}" \
      pref "${filter_priority}" u32 match ip dst "${address}/32" flowid "${STORAGE_CLASS}" || return
    filter_priority=$((filter_priority + 1))
  done
  for address in "${ipv6[@]}"; do
    tc filter add dev "${INTERFACE}" protocol ipv6 parent "${TC_HANDLE}" \
      pref "${filter_priority}" u32 match ip6 dst "${address}/128" flowid "${STORAGE_CLASS}" || return
    filter_priority=$((filter_priority + 1))
  done
}

if ! set_filters storage_ipv4 storage_ipv6; then
  if [[ ${installed} == true ]]; then
    rollback
  elif [[ -f ${STATE_FILE} ]]; then
    read -r -a old_ipv4 <<< "$(awk -F= '$1 == "storage_ipv4" { print $2 }' "${STATE_FILE}")"
    read -r -a old_ipv6 <<< "$(awk -F= '$1 == "storage_ipv6" { print $2 }' "${STATE_FILE}")"
    set_filters old_ipv4 old_ipv6 || die 'filter refresh failed and previous filters could not be restored'
  fi
  die 'could not apply destination filters'
fi

printf '%s\n' "${new_state}" > "${STATE_FILE}.tmp"
mv -f -- "${STATE_FILE}.tmp" "${STATE_FILE}"
installed=false
trap - ERR

echo "limitPort: ${INTERFACE} ${MODE} policy active at ${LIMIT_MBIT} Mbit/s"
tc class show dev "${INTERFACE}" | awk '$2 == "htb"'
