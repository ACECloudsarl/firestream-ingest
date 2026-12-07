#!/usr/bin/env bash
set -euo pipefail

[[ -S ${PM2_HOME:-/root/.pm2}/rpc.sock ]] || exit 0
hour=$(TZ=Europe/Berlin date +%H)
available=$(df -B1 --output=avail /home/server/encodings | awk 'NR == 2 { print $1 }')
[[ ${available} =~ ^[0-9]+$ ]]

status=$(pm2 jlist | node -e '
  const fs = require("node:fs")
  const job = JSON.parse(fs.readFileSync(0, "utf8")).find(app => app.pm_id === 9)
  if (job?.name !== "firestream-cold-stage") process.exit(1)
  console.log(job.pm2_env.status)
')

if (( 10#${hour} >= 17 || available < 64 * 1024 ** 3 )); then
  case "${status}" in
    stopped|stopping|errored) ;;
    *) pm2 stop 9 ;;
  esac
elif (( available >= 100 * 1024 ** 3 )) && [[ ${status} == stopped ]]; then
  pm2 start 9
fi
