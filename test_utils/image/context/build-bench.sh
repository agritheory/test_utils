#!/bin/bash
# Build /opt/bench for one Frappe release. Runs as the frappe user.

set -euo pipefail

FRAPPE_TAG="${1:?frappe tag required}"
ERPNEXT_TAG="${2:?erpnext tag required}"
HRMS_TAG="${3:?hrms tag required}"
PYTHON_VERSION="${4:?python version required}"
SETUP_CHROME="${5:?setup chrome flag required}"

export PATH="${HOME}/.local/bin:${PATH}"
export GIT_TERMINAL_PROMPT=0
export CI=Yes

git config --global user.email "ci@agritheory.dev"
git config --global user.name "test_utils"

curl -LsSf https://astral.sh/uv/install.sh | sh
export PATH="${HOME}/.local/bin:${PATH}"

uv python install "$PYTHON_VERSION"
py="$(uv python find "$PYTHON_VERSION")"
# uv marks this interpreter externally managed, so pip and ensurepip are refused.
uv tool install frappe-bench --python "$py"
export PATH="${HOME}/.local/bin:${PATH}"

git clone https://github.com/frappe/frappe.git /src/frappe
git -C /src/frappe checkout "$FRAPPE_TAG"

bench init /opt/bench \
	--frappe-path /src/frappe \
	--python "$py" \
	--skip-assets \
	--skip-redis-config-generation \
	--ignore-exist \
	--no-backups

cd /opt/bench
/opt/bench/env/bin/python -m pip install --upgrade 'pip>=25.3'
sed -i \
	-e 's/^watch:/# watch:/' \
	-e 's/^schedule:/# schedule:/' \
	-e 's/^redis_socketio:/# redis_socketio:/' \
	-e 's/^socketio:/# socketio:/' \
	Procfile

bench get-app --branch "$ERPNEXT_TAG" --resolve-deps --skip-assets https://github.com/frappe/erpnext.git
bench get-app --branch "$HRMS_TAG" --skip-assets https://github.com/frappe/hrms.git
printf '%s\n' frappe erpnext hrms > sites/apps.txt
bench setup requirements --python
# v15 google-api-python-client imports pkg_resources, which setuptools 82 removed.
/opt/bench/env/bin/python -m pip install 'setuptools>=70,<82'

if [ "$SETUP_CHROME" = "1" ]; then
	bench setup-chrome
fi

CI=Yes bench build --app frappe --app erpnext --app hrms
echo "Built bench at frappe ${FRAPPE_TAG}, erpnext ${ERPNEXT_TAG}, hrms ${HRMS_TAG}"
bench version
