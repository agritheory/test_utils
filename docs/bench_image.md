# Bench images

The `image` command builds two bench images and `.github/workflows/publish-bench.yml` pushes them to the `test_utils` package on GHCR. App workflows pull the image, restore `test_site`, and install only the app under test.

Publish images runs daily at 06:00 UTC. If an upstream release lands later in the day, use **Run workflow** (`workflow_dispatch`) to publish before the next scheduled run.

The database server stays a service container. `/opt/bench/ci/prepare.sh` is an explicit step because Actions replaces the container entrypoint.

## CLI

From a checkout of this repo:

```bash
python -m test_utils.image variants
python -m test_utils.image build v15-mariadb11
python -m test_utils.image smoke v15-mariadb11
python -m test_utils.image publish v15-mariadb11 --dry-run
```

`build` loads `test_utils:<variant>-local`. `smoke` restores that image against a temporary database and Redis and checks `bench --site test_site list-apps`. `publish --dry-run` prints the docker commands. Without `--dry-run`, publish pushes the floating tag and an immutable tag, or only moves the floating tag when that immutable tag is already in the registry. Pass `--repository` to publish somewhere other than `ghcr.io/agritheory/test_utils`.

## Tags

| Pull this | Frappe line | Base image | Database service |
| --- | --- | --- | --- |
| `ghcr.io/agritheory/test_utils:v15-mariadb11` | newest v15 frappe release that ERPNext and HRMS also published within one day | Ubuntu 24.04, Python 3.11, Node 20 | `mariadb:11.8` |
| `ghcr.io/agritheory/test_utils:v16-mariadb11` | newest v16 frappe release on that same one-day window | Ubuntu 26.04, Python 3.14, Node 24 | `mariadb:11.8` |

`v16postgres18` is planned and is not published. HRMS does not install on Postgres yet. The variant stays in `test_utils/image/variants.py` with `planned` set. Clear that field to publish `ghcr.io/agritheory/test_utils:v16postgres18` (Ubuntu 26.04, Python 3.14, Node 24, `postgres:18`).

`python -m test_utils.image resolve v15-mariadb11` prints the Frappe, ERPNext, and HRMS tags and the immutable tag (`v15.131.0-mariadb11-<revision>`). The revision hashes all three release tags, the variant settings, target platform, and Docker context files. New images must pass the restore smoke test before publication. A later run that finds the same immutable tag in GHCR only moves the floating tag.

The MariaDB images install frappe, ERPNext, and HRMS into the site snapshot.

The bench is at `/opt/bench` with `FRAPPE_BENCH=/opt/bench`. Full git history stays in each app checkout so `track_overrides` can read `git show <hash>:<path>` locally.

## Prepare

`/opt/bench/ci/prepare.sh` waits for `DB_HOST`, recreates the `test_site` user, loads the dump, makes `test_site` the default site, points `db_host` and the redis URLs at the service hostnames, and runs `bench --site test_site migrate`.

The bench belongs to the `frappe` user. `bench` called as root drops to `frappe`. Run other commands that write into `/opt/bench` (`yarn`, `pytest`) with `runuser -u frappe --`, so the web process can still write to the files they create.

The image has no PDF engine. An app whose tests render PDFs installs one in its own workflow, the same as other system dependencies such as `libcups2-dev`.

Inside a job container, service hostnames are the service keys. `127.0.0.1` is the container, which is not where the database is listening.

Set:

- `DB_HOST` to `mariadb` or `postgres`
- `DB_PORT` to `3306` or `5432`
- `DB_ROOT_PASSWORD` to `root`
- `FRAPPE_REDIS_CACHE` and `FRAPPE_REDIS_QUEUE`

## Example: agritheory/approvals

The [approvals v15 workflow](https://github.com/agritheory/approvals/pull/113) restores the bench and uses the app's `.github/helper` scripts to install approvals and run Playwright. It selects Node 22 for Flyin and runs `bench build --app approvals` after installing JavaScript dependencies. The image already contains the Frappe, ERPNext, and HRMS bundles.

Approvals sets `--innodb-snapshot-isolation=OFF` on its MariaDB 11.8 service to retain MariaDB 10.6 behavior for repeated role reassignment. This is specific to approvals; the bench image does not change database isolation.

```yaml
name: Pytest CI

on:
  push:
    branches: [version-15]
  pull_request:
    branches: [version-15]

permissions:
  contents: read
  packages: read

jobs:
  tests:
    runs-on: ubuntu-24.04
    container:
      image: ghcr.io/agritheory/test_utils:v15-mariadb11
    services:
      mariadb:
        image: mariadb:11.8
        env:
          MARIADB_ROOT_PASSWORD: root
        command: --character-set-server=utf8mb4 --collation-server=utf8mb4_unicode_ci --innodb-snapshot-isolation=OFF
        options: --health-cmd="healthcheck.sh --connect --innodb_initialized" --health-interval=5s --health-timeout=5s --health-retries=20
      redis:
        image: redis:7
        options: --health-cmd="redis-cli ping" --health-interval=5s --health-timeout=2s --health-retries=10
    env:
      BENCH_ROOT: /opt/bench
      DB_HOST: mariadb
      DB_PORT: "3306"
      DB_ROOT_PASSWORD: root
      FRAPPE_REDIS_CACHE: redis://redis:6379
      FRAPPE_REDIS_QUEUE: redis://redis:6379
    steps:
      - uses: actions/checkout@v7

      - name: Restore site
        run: |
          /opt/bench/ci/prepare.sh
          echo "127.0.0.1 test_site" >> /etc/hosts

      - uses: actions/setup-node@v7
        with:
          node-version: 22
          check-latest: true
      - run: corepack enable && corepack prepare yarn@1.22.22 --activate
      - name: Install approvals
        run: bash "$GITHUB_WORKSPACE/.github/helper/install_from_image.sh"
      - name: Run tests
        run: bash "$GITHUB_WORKSPACE/.github/helper/run_tests.sh"
```

A Postgres job is planned for when HRMS installs on Postgres. It will use `ghcr.io/agritheory/test_utils:v16postgres18`, a `postgres:18` service, `DB_HOST: postgres`, and `DB_PORT: "5432"`.

## Package visibility

`agritheory` is a user account and already publishes container packages. `ghcr.io/agritheory/test_utils` exists and is linked to this repo. GitHub has no API to change package visibility, so the one-time public switch is Package settings on the [test_utils package page](https://github.com/users/agritheory/packages/container/package/test_utils). The package is private until that switch is set. A `probe` tag is the scratch image used to create it.
