#!/bin/bash
# Create the test_site snapshot during image publish, or restore it in app CI.
# DUMP_ONLY=1 writes /snapshot/test_site.sql and /snapshot/test_site, then exits.
# Otherwise this waits for the database service, loads the baked dump, and points
# the site at DB_HOST and the redis URLs.

set -euo pipefail

BENCH_ROOT=/opt/bench
SITE=test_site
DB_TYPE="$(tr -d '[:space:]' < "${BENCH_ROOT}/ci/db-type")"
DB_ROOT_PASSWORD="${DB_ROOT_PASSWORD:-root}"
SNAPSHOT_DIR="${SNAPSHOT_DIR:-/snapshot}"

if [ "$DB_TYPE" = "postgres" ]; then
	DB_PORT="${DB_PORT:-5432}"
	DB_ROOT_USERNAME="${DB_ROOT_USERNAME:-postgres}"
else
	DB_PORT="${DB_PORT:-3306}"
	DB_ROOT_USERNAME="${DB_ROOT_USERNAME:-root}"
fi

if [ -z "${DB_HOST:-}" ]; then
	echo "DB_HOST is required" >&2
	exit 1
fi

wait_for_port() {
	local host="$1"
	local port="$2"
	local attempt
	for attempt in $(seq 1 60); do
		if (echo >"/dev/tcp/${host}/${port}") 2>/dev/null; then
			return 0
		fi
		sleep 2
	done
	echo "Timed out waiting for ${host}:${port}" >&2
	return 1
}

mysql_bin() {
	if command -v mariadb >/dev/null 2>&1; then
		printf '%s\n' mariadb
	else
		printf '%s\n' mysql
	fi
}

dump_bin() {
	if command -v mariadb-dump >/dev/null 2>&1; then
		printf '%s\n' mariadb-dump
	else
		printf '%s\n' mysqldump
	fi
}

mysql_exec() {
	MYSQL_PWD="$DB_ROOT_PASSWORD" "$(mysql_bin)" \
		--skip-ssl \
		--host "$DB_HOST" \
		--port "$DB_PORT" \
		--user "$DB_ROOT_USERNAME" \
		--batch \
		--execute "$1"
}

site_db_password() {
	"${BENCH_ROOT}/env/bin/python" - <<'PY'
import json

with open("/opt/bench/sites/test_site/site_config.json", encoding="utf-8") as handle:
	print(json.load(handle)["db_password"])
PY
}

configure_bench() {
	cd "$BENCH_ROOT"
	bench use "$SITE"
	bench set-config -g db_host "$DB_HOST"
	bench set-config -g root_password "$DB_ROOT_PASSWORD"
	bench --site "$SITE" set-config db_host "$DB_HOST"
	bench --site "$SITE" set-config db_port "$DB_PORT"
	if [ "$DB_TYPE" = "postgres" ]; then
		bench set-config -g root_login "$DB_ROOT_USERNAME"
	fi
	if [ -n "${FRAPPE_REDIS_CACHE:-}" ]; then
		local queue="${FRAPPE_REDIS_QUEUE:-$FRAPPE_REDIS_CACHE}"
		bench set-config -g redis_cache "$FRAPPE_REDIS_CACHE"
		bench set-config -g redis_queue "$queue"
		bench set-config -g redis_socketio "$queue"
	fi
}

start_snapshot_redis() {
	if redis-cli ping >/dev/null 2>&1; then
		return
	fi
	redis-server --daemonize yes --bind 127.0.0.1 --port 6379 --protected-mode no --save "" --appendonly no
}

create_site() {
	cd "$BENCH_ROOT"
	local -a args=(
		bench new-site "$SITE"
		--force
		--admin-password admin
		--db-root-username "$DB_ROOT_USERNAME"
		--db-root-password "$DB_ROOT_PASSWORD"
		--db-host "$DB_HOST"
		--db-port "$DB_PORT"
		--db-name "$SITE"
		--db-password "$SITE"
		--db-type "$DB_TYPE"
	)
	if [ "$DB_TYPE" = "mariadb" ]; then
		mysql_exec "SET GLOBAL character_set_server = 'utf8mb4'"
		mysql_exec "SET GLOBAL collation_server = 'utf8mb4_unicode_ci'"
		args+=(--mariadb-user-host-login-scope=%)
	fi
	"${args[@]}"
	bench use "$SITE"
	# install-app on v16 enqueues work. The snapshot container has no Redis service.
	if [ -z "${FRAPPE_REDIS_CACHE:-}" ]; then
		start_snapshot_redis
		bench set-config -g redis_cache redis://127.0.0.1:6379
		bench set-config -g redis_queue redis://127.0.0.1:6379
		bench set-config -g redis_socketio redis://127.0.0.1:6379
	fi
	if [ "$DB_TYPE" = "mariadb" ]; then
		bench --site "$SITE" install-app erpnext
		bench --site "$SITE" install-app hrms
	fi
}

dump_site() {
	mkdir -p "$SNAPSHOT_DIR"
	rm -rf "${SNAPSHOT_DIR}/test_site"
	cp -a "${BENCH_ROOT}/sites/${SITE}" "${SNAPSHOT_DIR}/test_site"
	if [ "$DB_TYPE" = "postgres" ]; then
		PGPASSWORD="$SITE" pg_dump \
			--host "$DB_HOST" \
			--port "$DB_PORT" \
			--username "$SITE" \
			--no-owner \
			--no-acl \
			"$SITE" > "${SNAPSHOT_DIR}/test_site.sql"
	else
		MYSQL_PWD="$DB_ROOT_PASSWORD" "$(dump_bin)" \
			--skip-ssl \
			--host "$DB_HOST" \
			--port "$DB_PORT" \
			--user "$DB_ROOT_USERNAME" \
			--single-transaction \
			--routines \
			--triggers \
			--no-tablespaces \
			"$SITE" > "${SNAPSHOT_DIR}/test_site.sql"
	fi
	test -s "${SNAPSHOT_DIR}/test_site.sql"
	test -f "${SNAPSHOT_DIR}/test_site/site_config.json"
}

restore_mariadb() {
	local password="$1"
	mysql_exec "CREATE DATABASE IF NOT EXISTS \`${SITE}\` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
	mysql_exec "CREATE OR REPLACE USER '${SITE}'@'%' IDENTIFIED BY '${password}'"
	mysql_exec "GRANT ALL PRIVILEGES ON \`${SITE}\`.* TO '${SITE}'@'%'"
	mysql_exec "FLUSH PRIVILEGES"
	MYSQL_PWD="$password" "$(mysql_bin)" \
		--skip-ssl \
		--host "$DB_HOST" \
		--port "$DB_PORT" \
		--user "$SITE" \
		"$SITE" < "${BENCH_ROOT}/ci/test_site.sql"
}

restore_postgres() {
	local password="$1"
	PGPASSWORD="$DB_ROOT_PASSWORD" psql \
		--host "$DB_HOST" \
		--port "$DB_PORT" \
		--username "$DB_ROOT_USERNAME" \
		--dbname postgres \
		-v ON_ERROR_STOP=1 \
		-c "DROP DATABASE IF EXISTS ${SITE}" \
		-c "DROP ROLE IF EXISTS ${SITE}" \
		-c "CREATE ROLE ${SITE} LOGIN PASSWORD '${password}'" \
		-c "CREATE DATABASE ${SITE} OWNER ${SITE}"
	PGPASSWORD="$DB_ROOT_PASSWORD" psql \
		--host "$DB_HOST" \
		--port "$DB_PORT" \
		--username "$DB_ROOT_USERNAME" \
		--dbname "$SITE" \
		-v ON_ERROR_STOP=1 \
		-f "${BENCH_ROOT}/ci/test_site.sql"
	PGPASSWORD="$DB_ROOT_PASSWORD" psql \
		--host "$DB_HOST" \
		--port "$DB_PORT" \
		--username "$DB_ROOT_USERNAME" \
		--dbname "$SITE" \
		-v ON_ERROR_STOP=1 \
		-c "REASSIGN OWNED BY ${DB_ROOT_USERNAME} TO ${SITE}" \
		-c "GRANT ALL ON SCHEMA public TO ${SITE}"
}

if [ "${DUMP_ONLY:-}" != "1" ]; then
	printf 'Bench image: %s\n' "$(<"$BENCH_ROOT/ci/image-tag")"
	printf 'Frappe: %s\n' "$(<"$BENCH_ROOT/ci/frappe-tag")"
	printf 'ERPNext: %s\n' "$(<"$BENCH_ROOT/ci/erpnext-tag")"
	printf 'HRMS: %s\n' "$(<"$BENCH_ROOT/ci/hrms-tag")"
	"$BENCH_ROOT/env/bin/python" --version
	printf 'Node: %s\n' "$(node --version)"
fi

wait_for_port "$DB_HOST" "$DB_PORT"

if [ "${DUMP_ONLY:-}" = "1" ]; then
	create_site
	dump_site
	exit 0
fi

password="$(site_db_password)"
if [ "$DB_TYPE" = "postgres" ]; then
	restore_postgres "$password"
else
	restore_mariadb "$password"
fi
configure_bench
cd "$BENCH_ROOT"
bench --site "$SITE" migrate
