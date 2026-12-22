# Track Overrides

`track-overrides` compares annotated method overrides with the upstream method they were written against.

When a local checkout of that upstream app is on disk, the current method is the working tree file and the annotated method is `git show <HASH>:<PATH>` in that checkout. A bench image sets `FRAPPE_BENCH=/opt/bench`, and the check also looks at `/opt/bench/apps/<repo>` and at `apps/<repo>` walking up from the working directory. Identical method text produces no report, including when `HEAD` is a newer commit than the annotated hash.

The historical blob is read from GitHub only when the local clone does not contain that commit. When no local checkout has the file, the check uses the GitHub branch tip for `--base-branch` (or the pull request base ref in the action).


## Method Annotation

To track the overrides, the methods must have a comment with the following structure:

```
"""
APP: <app_name>
HASH: <commit_hash>
REPO: <repository_url>
PATH: <file_path>
METHOD: <method_name>
"""
```

- **APP**: The app that contains this override (e.g. `frappe`, `inventory_tools`). Required for pre-commit to correctly scope checks when using `--app` or `--directory`.
- **HASH**: Commit hash of the upstream version when this override was last validated.
- **REPO**: Upstream repository URL.
- **PATH**: Path to the file in the upstream repo.
- **METHOD**: Method name being overridden.

### Example
```python
def is_system_manager_disabled(user):
    """
    APP: frappe
    HASH: 171e1d0159cda3b8d9415527590c9c3ca0c827be
    REPO: https://github.com/frappe/frappe/
    PATH: frappe/core/doctype/user/user.py
    METHOD: is_system_manager_disabled
    """
    # Method implementation here
    pass
```

## Pre-commit Usage

For **monorepos** (bench structure with apps/frappe, apps/erpnext, etc.), use `--directory .` to scan
the entire workspace—matching GHA behavior. Optionally add `--app` to limit which apps are checked:

```yaml
# Check all apps
- id: track_overrides
  args: ['--directory', '.', '--base-branch', 'version-15']

# Or only frappe and erpnext (requires APP in annotations)
- id: track_overrides
  args: ['--directory', '.', '--app', 'frappe', '--app', 'erpnext', '--base-branch', 'version-15']
```

For **single-app repos**, use `--app`:

```yaml
- id: track_overrides
  args: ['--app', 'inventory_tools', '--base-branch', 'version-15']
```

## GitHub Action Usage

To use the `track-overrides` GitHub Action in your workflow, follow these steps:

### 1. Create a Workflow File

Create a new GitHub Actions workflow file in your repository, e.g., `.github/workflows/overrides.yml`, and add the following content:

```yaml
name: Track Overrides

on:
  pull_request:

jobs:
  track_overrides:
    runs-on: ubuntu-latest
    name: Track Overrides
    steps:
      - name: Checkout repository
        uses: actions/checkout@v7

      - name: Track Overrides
        uses: agritheory/test_utils/actions/track_overrides@main
        with:
          post-comment: false
```