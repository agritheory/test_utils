# Bench images

The `image` command builds two bench images and `.github/workflows/publish-bench.yml` pushes them to the `test_utils` package on GHCR. App workflows pull the image, restore `test_site`, and install only the app under test.

While approvals is moving onto the image, a push to `cached_base_image` publishes the same tags. Remove that `push` trigger from the workflow once the approvals version-15 job is green. The daily schedule and `workflow_dispatch` stay.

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

This replaces the bench install in [approvals pytest.yml](https://github.com/agritheory/approvals/blob/version-15/.github/workflows/pytest.yml). That workflow clones Frappe, ERPNext, and HRMS on every run. The image already has those apps. `version-14` stays on the current install scripts, because there is no v14 image.

`version-15` pulls `v15-mariadb11`. `version-16` pulls `v16-mariadb11`. `ensure_bench_web.sh` has to honor `BENCH_ROOT=/opt/bench`.

```yaml
name: Pytest CI

on:
  push:
    branches: [version-15, version-16]
  pull_request:

permissions:
  contents: read
  packages: read

jobs:
  tests:
    runs-on: ubuntu-24.04
    strategy:
      fail-fast: false
      matrix:
        include:
          - frappe-branch: version-15
            image: ghcr.io/agritheory/test_utils:v15-mariadb11
          - frappe-branch: version-16
            image: ghcr.io/agritheory/test_utils:v16-mariadb11
    if: github.base_ref == matrix.frappe-branch || (github.event_name == 'push' && github.ref_name == matrix.frappe-branch)
    container:
      image: ${{ matrix.image }}
      credentials:
        username: ${{ github.actor }}
        password: ${{ secrets.GITHUB_TOKEN }}
    services:
      mariadb:
        image: mariadb:11.8
        env:
          MARIADB_ROOT_PASSWORD: root
        command: ["--character-set-server=utf8mb4", "--collation-server=utf8mb4_unicode_ci"]
      redis:
        image: redis:7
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

      - name: Install approvals
        working-directory: /opt/bench
        run: |
          bench get-app approvals "$GITHUB_WORKSPACE" --skip-assets
          bench --site test_site install-app approvals
          bench set-config -g server_script_enabled 1
          bench --site test_site set-config allow_tests 1 --parse
          bench --site test_site set-config developer_mode 1 --parse
          bench --site test_site set-config throttle_user_limit 100 --parse
          bench --site test_site set-config host_name http://test_site:8000
          runuser -u frappe -- bash -c "cd apps/approvals && yarn --prefer-offline && yarn build"
          bench build --app approvals
          bench setup requirements --dev
          bench --site test_site execute approvals.tests.setup.before_test

      - name: Run tests
        working-directory: /opt/bench
        run: |
          bash "$GITHUB_WORKSPACE/.github/helper/ensure_bench_web.sh"
          python -m playwright install-deps chromium
          runuser -u frappe -- python -m playwright install chromium
          set -o pipefail
          runuser -u frappe -- pytest apps/approvals/approvals/tests \
            --browser chromium \
            --cov=approvals \
            --cov-report=xml:apps/approvals/coverage.xml \
            --cov-report=term-missing \
            --disable-warnings -s | tee apps/approvals/pytest-coverage.txt

      - name: Pytest coverage comment
        uses: MishaKav/pytest-coverage-comment@main
        with:
          pytest-coverage-path: /opt/bench/apps/approvals/pytest-coverage.txt
          pytest-xml-coverage-path: /opt/bench/apps/approvals/coverage.xml
```

A Postgres job is planned for when HRMS installs on Postgres. It will use `ghcr.io/agritheory/test_utils:v16postgres18`, a `postgres:18` service, `DB_HOST: postgres`, and `DB_PORT: "5432"`.

## Package visibility

`agritheory` is a user account and already publishes container packages. `ghcr.io/agritheory/test_utils` exists and is linked to this repo. GitHub has no API to change package visibility, so the one-time public switch is Package settings on the [test_utils package page](https://github.com/users/agritheory/packages/container/package/test_utils). The package is private until that switch is set. A `probe` tag is the scratch image used to create it.
