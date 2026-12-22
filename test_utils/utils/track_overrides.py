"""Shared utilities for tracking method overrides across repositories."""

import difflib
import os
import pathlib
import re
import subprocess

import requests


class UpstreamFetchError(Exception):
	"""GitHub could not be reached. Distinct from an override actually having changed."""


def download_file_from_commit(repo_url, commit_hash, file_path):
	repo_url_split = repo_url.strip("/").split("/")
	username, repo_name = repo_url_split[-2], repo_url_split[-1]
	token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")

	if token:
		# raw.githubusercontent.com rate limits per IP and ignores the token, which 429s on
		# shared CI runners. The contents API honours it.
		response = requests.get(
			f"https://api.github.com/repos/{username}/{repo_name}/contents/{file_path}",
			params={"ref": commit_hash},
			headers={
				"Authorization": f"token {token}",
				"Accept": "application/vnd.github.raw",
			},
		)
	else:
		response = requests.get(
			f"https://raw.githubusercontent.com/{username}/{repo_name}/{commit_hash}/{file_path}"
		)

	if response.status_code == 200:
		return response.text
	raise UpstreamFetchError(
		f"Failed to fetch file {file_path} from commit {commit_hash}: "
		f"{response.status_code} - {response.reason}"
	)


def extract_method(source_code, method_name):
	if not source_code:
		return None

	method_pattern = re.compile(
		rf"def\s+{re.escape(method_name)}\s*\(.*?\):.*?(?=^\s*def\s+|\Z)",
		re.DOTALL | re.MULTILINE,
	)
	match = method_pattern.search(source_code)
	return match.group(0) if match else None


def repo_name_from_url(repo_url):
	return repo_url.strip("/").split("/")[-1]


def find_local_repo(repo_url):
	"""Return a local git checkout for this upstream repo, when one is on disk."""
	repo_name = repo_name_from_url(repo_url)
	candidates = []
	if bench := os.environ.get("FRAPPE_BENCH"):
		candidates.append(pathlib.Path(bench) / "apps" / repo_name)
	candidates.append(pathlib.Path("/opt/bench/apps") / repo_name)
	cwd = pathlib.Path.cwd()
	for parent in [cwd, *cwd.parents]:
		candidates.append(parent / "apps" / repo_name)
		if parent.name == "apps":
			candidates.append(parent / repo_name)

	seen = set()
	for path in candidates:
		key = str(path)
		if key in seen:
			continue
		seen.add(key)
		if (path / ".git").exists():
			return path
	return None


def read_working_tree_file(repo, file_path):
	candidate = repo / file_path
	if not candidate.is_file():
		return None
	return candidate.read_text(encoding="utf-8", errors="replace")


def read_file_at_commit(repo, commit, file_path):
	result = subprocess.run(
		["git", "-C", str(repo), "show", f"{commit}:{file_path}"],
		capture_output=True,
		text=True,
		check=False,
	)
	if result.returncode != 0:
		return None
	return result.stdout


def local_override_sources(repo_url, commit_hash, file_path):
	"""Return (annotated blob, working tree) from a local checkout.

	Returns None when that checkout does not have the file. The historical
	blob is fetched from GitHub when the local clone does not contain the commit.
	"""
	local_repo = find_local_repo(repo_url)
	if local_repo is None:
		return None
	new_content = read_working_tree_file(local_repo, file_path)
	if new_content is None:
		return None
	old_content = read_file_at_commit(local_repo, commit_hash, file_path)
	if old_content is None:
		old_content = download_file_from_commit(repo_url, commit_hash, file_path)
	return old_content, new_content


def compare_method_diff(old_method, new_method):
	if not old_method or not new_method:
		return None
	diff = difflib.unified_diff(
		old_method.splitlines(),
		new_method.splitlines(),
		lineterm="",
		fromfile="old",
		tofile="new",
	)
	return "\n".join(diff)
