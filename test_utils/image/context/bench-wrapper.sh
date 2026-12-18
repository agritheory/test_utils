#!/bin/bash
# Root invocations of bench drop to the frappe user that owns /opt/bench.
# Bench exits when uid 0 has no frappe_user configured.

set -euo pipefail

real_bench=/home/frappe/.local/bin/bench

if [ "$(id -u)" -eq 0 ]; then
	# Job env (CI, redis URLs) stays. HOME is the frappe user so bench does not write under /root.
	exec runuser -u frappe --preserve-environment -- env \
		HOME=/home/frappe \
		USER=frappe \
		LOGNAME=frappe \
		PATH="/opt/bench/env/bin:/home/frappe/.local/bin:${PATH}" \
		"$real_bench" "$@"
fi

exec "$real_bench" "$@"
