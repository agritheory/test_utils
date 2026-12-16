#!/bin/bash
# Build /opt/bench for one Frappe release. Runs as the frappe user.

set -euo pipefail

FRAPPE_TAG="${1:?frappe tag required}"
PYTHON_VERSION="${2:?python version required}"
SETUP_CHROME="${3:?setup chrome flag required}"

export PATH="${HOME}/.local/bin:${PATH}"
export GIT_TERMINAL_PROMPT=0
export CI=Yes

git config --global user.email "ci@agritheory.dev"
git config --global user.name "test_utils"

curl -LsSf https://astral.sh/uv/install.sh | sh
export PATH="${HOME}/.local/bin:${PATH}"

uv python install "$PYTHON_VERSION"
py="$(uv python find "$PYTHON_VERSION")"
"$py" -m ensurepip
"$py" -m pip install --upgrade 'pip>=25.3'
"$py" -m pip install frappe-bench
scripts="$("$py" -c 'import sysconfig; print(sysconfig.get_path("scripts"))')"
mkdir -p "${HOME}/.local/bin"
if [ "${scripts}/bench" != "${HOME}/.local/bin/bench" ]; then
	ln -sfn "${scripts}/bench" "${HOME}/.local/bin/bench"
fi
export PATH="${HOME}/.local/bin:${PATH}"

git clone https://github.com/frappe/frappe.git /src/frappe
git -C /src/frappe checkout "$FRAPPE_TAG"

bench init /opt/bench \
	--frappe-path /src/frappe \
	--python "$py" \
	--skip-assets \
	--skip-redis-config-generation \
	--ignore-exist \
	--no-backups \
	--no-rollback

cd /opt/bench
/opt/bench/env/bin/python -m pip install --upgrade 'pip>=25.3'
sed -i \
	-e 's/^watch:/# watch:/' \
	-e 's/^schedule:/# schedule:/' \
	-e 's/^redis_socketio:/# redis_socketio:/' \
	-e 's/^socketio:/# socketio:/' \
	Procfile

bench get-app --branch "$FRAPPE_TAG" --resolve-deps --skip-assets https://github.com/frappe/erpnext.git
bench get-app --branch "$FRAPPE_TAG" --skip-assets https://github.com/frappe/hrms.git
printf '%s\n' frappe erpnext hrms > sites/apps.txt
bench setup requirements --python

if [ "$SETUP_CHROME" = "1" ]; then
	bench setup-chrome
fi

CI=Yes bench build --app frappe --app erpnext --app hrms
echo "Built bench at ${FRAPPE_TAG}"
bench version
