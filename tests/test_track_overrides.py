import subprocess

import pytest

from test_utils.pre_commit.track_overrides import check_tracked_methods


def git(repo, *args):
	subprocess.run(
		["git", "-C", str(repo), *args],
		check=True,
		capture_output=True,
		text=True,
	)


def init_upstream(tmp_path, source):
	repo = tmp_path / "apps" / "frappe"
	method = repo / "frappe" / "core" / "doctype" / "user" / "user.py"
	method.parent.mkdir(parents=True)
	method.write_text(source)
	git(repo, "init", "-b", "main")
	git(repo, "config", "user.email", "ci@example.com")
	git(repo, "config", "user.name", "ci")
	git(repo, "add", ".")
	git(repo, "commit", "-m", "base")
	sha = subprocess.check_output(
		["git", "-C", str(repo), "rev-parse", "HEAD"],
		text=True,
	).strip()
	return repo, method, sha


def write_annotation(directory, sha):
	directory.mkdir()
	(directory / "hooks.py").write_text(
		f'''
def is_system_manager_disabled(user):
	"""
	APP: frappe
	HASH: {sha}
	REPO: https://github.com/frappe/frappe/
	PATH: frappe/core/doctype/user/user.py
	METHOD: is_system_manager_disabled
	"""
	return False
'''
	)


def forbid_network(*args, **kwargs):
	raise AssertionError("track_overrides contacted GitHub")


@pytest.fixture
def offline(monkeypatch):
	monkeypatch.setattr("test_utils.utils.track_overrides.requests.get", forbid_network)
	monkeypatch.setattr(
		"test_utils.pre_commit.track_overrides.requests.get", forbid_network
	)


def test_local_checkout_reports_method_diff(tmp_path, monkeypatch, offline):
	source = "def is_system_manager_disabled(user):\n\treturn False\n"
	repo, method, sha = init_upstream(tmp_path, source)
	method.write_text("def is_system_manager_disabled(user):\n\treturn True\n")
	app = tmp_path / "myapp"
	write_annotation(app, sha)
	monkeypatch.setenv("FRAPPE_BENCH", str(tmp_path))

	changed, unverified = check_tracked_methods(str(app), "version-15")

	assert unverified == []
	assert len(changed) == 1
	assert "is_system_manager_disabled" in changed[0]["title"]
	assert "return True" in changed[0]["diff"]
	assert (repo / ".git").exists()


def test_local_checkout_ignores_identical_method(tmp_path, monkeypatch, offline):
	source = "def is_system_manager_disabled(user):\n\treturn False\n"
	_, _, sha = init_upstream(tmp_path, source)
	app = tmp_path / "myapp"
	write_annotation(app, sha)
	monkeypatch.setenv("FRAPPE_BENCH", str(tmp_path))

	changed, unverified = check_tracked_methods(str(app), "version-15")

	assert changed == []
	assert unverified == []
