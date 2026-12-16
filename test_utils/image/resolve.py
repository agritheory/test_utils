"""Resolve the Frappe release baked into a bench image.

The newest stable vMAJOR.MINOR.PATCH tag present on frappe, erpnext, and hrms.
Pre-releases and git peel duplicates are ignored.
"""

import re
import subprocess

REPOS = ("frappe", "erpnext", "hrms")


def parse_tag_names(lines: list[str], major: str) -> set[str]:
	"""Keep stable tags for one major version from `git ls-remote --tags` lines."""
	pattern = re.compile(rf"^v{re.escape(major)}\.[0-9]+\.[0-9]+$")
	found = set()
	for line in lines:
		name = line.strip().split()[-1] if line.strip() else ""
		if name.endswith("^{}"):
			name = name[:-3]
		name = name.removeprefix("refs/tags/")
		if pattern.fullmatch(name):
			found.add(name)
	return found


def version_key(tag: str) -> tuple[int, ...]:
	return tuple(int(part) for part in tag.lstrip("v").split("."))


def highest_common(tag_sets: list[set[str]]) -> str | None:
	if not tag_sets:
		return None
	common = set.intersection(*tag_sets) if tag_sets else set()
	if not common:
		return None
	return sorted(common, key=version_key)[-1]


def ls_remote_tags(repo: str, major: str) -> list[str]:
	result = subprocess.run(
		[
			"git",
			"ls-remote",
			"--tags",
			f"https://github.com/frappe/{repo}.git",
			f"refs/tags/v{major}.*",
		],
		check=True,
		capture_output=True,
		text=True,
	)
	return result.stdout.splitlines()


def resolve_frappe_tag(major: str) -> str:
	tag_sets = [parse_tag_names(ls_remote_tags(repo, major), major) for repo in REPOS]
	common = highest_common(tag_sets)
	if common is None:
		raise SystemExit(f"No shared stable v{major} tag across frappe, erpnext, and hrms")
	return common
