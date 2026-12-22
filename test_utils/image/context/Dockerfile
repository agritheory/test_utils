# syntax=docker/dockerfile:1

ARG BASE_IMAGE=ubuntu:24.04
FROM ${BASE_IMAGE} AS bench

ENV DEBIAN_FRONTEND=noninteractive \
	CI=Yes \
	FRAPPE_BENCH=/opt/bench \
	FRAPPE_DOCKER_BUILD=1 \
	PIP_ROOT_USER_ACTION=ignore \
	COREPACK_ENABLE_DOWNLOAD_PROMPT=0 \
	PATH="/usr/local/bin:/opt/bench/env/bin:/home/frappe/.local/bin:${PATH}"

ARG DB=mariadb
RUN ok=0; \
	for attempt in 1 2 3; do \
		apt-get update && ok=1 && break; \
		echo "apt-get update failed (attempt ${attempt}), retrying" >&2; \
		sleep 15; \
	done; \
	test "$ok" = 1 \
	&& apt-get install -y --no-install-recommends \
		ca-certificates \
		curl \
		git \
		build-essential \
		pkg-config \
		xz-utils \
		redis-server \
		mariadb-client \
		libmariadb-dev \
	&& if [ "$DB" = "postgres" ]; then \
		apt-get install -y --no-install-recommends postgresql-client libpq-dev; \
	fi \
	&& rm -rf /var/lib/apt/lists/*

ARG NODE_VERSION=20
RUN node_arch="$(dpkg --print-architecture)" \
	&& case "$node_arch" in \
		amd64) node_arch=x64 ;; \
		arm64) node_arch=arm64 ;; \
		*) echo "unsupported architecture ${node_arch}" >&2; exit 1 ;; \
	esac \
	&& sums="$(curl -fsSL "https://nodejs.org/dist/latest-v${NODE_VERSION}.x/SHASUMS256.txt")" \
	&& tarball="$(printf '%s\n' "$sums" | awk -v arch="$node_arch" '$2 ~ ("linux-" arch "\\.tar\\.xz$") { print $2; exit }')" \
	&& version="$(printf '%s\n' "$tarball" | sed -E 's/^node-v([0-9.]+)-linux-.*$/\1/')" \
	&& test -n "$version" \
	&& curl -fsSL "https://nodejs.org/dist/v${version}/${tarball}" -o /tmp/node.tar.xz \
	&& tar -xJf /tmp/node.tar.xz -C /usr/local --strip-components=1 \
	&& rm /tmp/node.tar.xz \
	&& corepack enable \
	&& { corepack prepare yarn@1.22.22 --activate || npm install -g yarn@1.22.22; }

RUN useradd --create-home --shell /bin/bash frappe \
	&& mkdir -p /opt/bench /src \
	&& chown -R frappe:frappe /opt/bench /src \
	&& git config --system --add safe.directory '*'

COPY build-bench.sh /tmp/build-bench.sh
ARG FRAPPE_TAG=v15.0.0
ARG ERPNEXT_TAG=v15.0.0
ARG HRMS_TAG=v15.0.0
ARG PYTHON_VERSION=3.11
ARG SETUP_CHROME=0
RUN chmod 755 /tmp/build-bench.sh \
	&& runuser -u frappe -- /tmp/build-bench.sh \
		"$FRAPPE_TAG" "$ERPNEXT_TAG" "$HRMS_TAG" "$PYTHON_VERSION" "$SETUP_CHROME" \
	&& rm /tmp/build-bench.sh

COPY prepare.sh /opt/bench/ci/prepare.sh
COPY bench-wrapper.sh /usr/local/bin/bench
RUN chmod 755 /opt/bench/ci/prepare.sh /usr/local/bin/bench \
	&& printf '%s\n' "$DB" > /opt/bench/ci/db-type \
	&& chown -R frappe:frappe /opt/bench \
	&& printf '%s\n' "$FRAPPE_TAG" > /opt/bench/ci/frappe-tag \
	&& printf '%s\n' "$ERPNEXT_TAG" > /opt/bench/ci/erpnext-tag \
	&& printf '%s\n' "$HRMS_TAG" > /opt/bench/ci/hrms-tag

LABEL org.opencontainers.image.source="https://github.com/agritheory/test_utils" \
	io.agritheory.frappe.ref="${FRAPPE_TAG}" \
	io.agritheory.erpnext.ref="${ERPNEXT_TAG}" \
	io.agritheory.hrms.ref="${HRMS_TAG}" \
	io.agritheory.db="${DB}"

WORKDIR /opt/bench

FROM bench AS final

COPY snapshot/test_site.sql /opt/bench/ci/test_site.sql
COPY snapshot/test_site /opt/bench/sites/test_site
ARG IMAGE_TAG=local
RUN printf '%s\n' "$IMAGE_TAG" > /opt/bench/ci/image-tag \
	&& chown -R frappe:frappe /opt/bench/sites/test_site /opt/bench/ci/test_site.sql

WORKDIR /opt/bench
