import json
import subprocess
from dataclasses import replace
from datetime import date
from pathlib import Path

import pytest

from test_utils.image import docker
from test_utils.image.cli import main
from test_utils.image.docker import buildx_build, immutable_tag
from test_utils.image.resolve import Release, match_release, parse_release_page
from test_utils.image.variants import get_variant


def test_parse_release_page_drops_prereleases_and_other_majors():
	payload = [
		{
			"tag_name": "v15.1.0",
			"published_at": "2026-01-02T03:04:05Z",
			"draft": False,
			"prerelease": False,
		},
		{
			"tag_name": "v15.2.0-rc.1",
			"published_at": "2026-01-03T03:04:05Z",
			"draft": False,
			"prerelease": True,
		},
		{
			"tag_name": "v15.2.0",
			"published_at": "2026-01-04T03:04:05Z",
			"draft": True,
			"prerelease": False,
		},
		{
			"tag_name": "v16.0.0",
			"published_at": "2026-01-04T03:04:05Z",
			"draft": False,
			"prerelease": False,
		},
		{
			"tag_name": "v15.3.0",
			"published_at": "2026-01-05T03:04:05Z",
			"draft": False,
			"prerelease": False,
		},
	]
	assert parse_release_page(payload, "15") == [
		(date(2026, 1, 2), "v15.1.0"),
		(date(2026, 1, 5), "v15.3.0"),
	]


def test_match_release_follows_the_publish_day():
	releases = {
		"frappe": [
			(date(2026, 12, 15), "v15.131.0"),
			(date(2026, 9, 8), "v15.64.0"),
		],
		"erpnext": [
			(date(2026, 12, 16), "v15.129.0"),
			(date(2026, 12, 16), "v15.129.1"),
			(date(2026, 9, 8), "v15.64.0"),
		],
		"hrms": [
			(date(2026, 12, 16), "v15.64.13"),
			(date(2026, 9, 8), "v15.64.0"),
		],
	}
	assert match_release(releases) == Release("v15.131.0", "v15.129.1", "v15.64.13")


def test_match_release_skips_a_frappe_tag_the_others_have_not_published():
	releases = {
		"frappe": [
			(date(2026, 12, 15), "v16.66.0"),
			(date(2026, 12, 9), "v16.65.0"),
		],
		"erpnext": [
			(date(2026, 12, 9), "v16.63.0"),
		],
		"hrms": [
			(date(2026, 12, 16), "v16.61.0"),
			(date(2026, 12, 8), "v16.60.3"),
		],
	}
	assert match_release(releases) == Release("v16.65.0", "v16.63.0", "v16.60.3")


def test_variants_json_matches_actions_matrix(capsys):
	assert main(["variants", "--json"]) == 0
	data = json.loads(capsys.readouterr().out)
	assert [row["variant"] for row in data["include"]] == [
		"v15-mariadb11",
		"v16-mariadb11",
	]


def test_postgres_variant_is_planned(capsys):
	assert main(["variants"]) == 0
	output = capsys.readouterr().out
	assert "v16postgres18 planned: HRMS does not install on Postgres yet" in output


def test_build_args_follow_the_variant():
	expected = {
		"v15-mariadb11": ("ubuntu:24.04", "3.11", "20", "mariadb", "0", "bench"),
		"v16-mariadb11": ("ubuntu:26.04", "3.14", "24", "mariadb", "1", "bench"),
		"v16postgres18": ("ubuntu:26.04", "3.14", "24", "postgres", "1", "final"),
	}
	for name, (base, python, node, db, chrome, target) in expected.items():
		variant = get_variant(name)
		command = buildx_build(
			Path("/ctx"),
			variant,
			Release("v15.131.0", "v15.129.1", "v15.64.13"),
			target=target,
			tags=[f"bench:{name}"],
			load=target == "bench",
			push=target == "final",
		)
		text = " ".join(command)
		assert f"BASE_IMAGE={base}" in text
		assert "FRAPPE_TAG=v15.131.0" in text
		assert "ERPNEXT_TAG=v15.129.1" in text
		assert "HRMS_TAG=v15.64.13" in text
		assert f"PYTHON_VERSION={python}" in text
		assert f"NODE_VERSION={node}" in text
		assert f"DB={db}" in text
		assert f"SETUP_CHROME={chrome}" in text
		assert command[command.index("--target") + 1] == target


def test_same_frappe_release_rebuilds_for_changed_inputs(tmp_path, monkeypatch):
	variant = get_variant("v15-mariadb11")
	release = Release("v15.131.0", "v15.129.1", "v15.64.13")
	tag = immutable_tag(variant, release)
	assert tag != immutable_tag(replace(variant, python="3.13"), release)
	assert tag != immutable_tag(variant, replace(release, hrms="v15.64.14"))
	for name in docker.CONTEXT_FILES:
		(tmp_path / name).write_bytes((docker.context_dir() / name).read_bytes())
	monkeypatch.setattr(docker, "context_dir", lambda: tmp_path)
	assert tag == immutable_tag(variant, release)
	(tmp_path / "prepare.sh").write_text("exit 1")
	assert tag != immutable_tag(variant, release)


@pytest.mark.parametrize(
	"error",
	[
		"ERROR: ghcr.io/example/bench:v15: not found",
		"ERROR: manifest unknown: requested manifest does not exist",
	],
)
def test_missing_manifest_is_a_cache_miss(monkeypatch, error):
	monkeypatch.setattr(
		subprocess,
		"run",
		lambda cmd, **kwargs: subprocess.CompletedProcess(cmd, 1, stderr=error),
	)
	assert not docker.registry_has("ghcr.io/example/bench:v15")


@pytest.mark.parametrize(
	"error",
	["401 Unauthorized", "403 Forbidden", "429 Too Many Requests", "connection timed out"],
)
def test_registry_failure_stops_before_build(monkeypatch, error):
	def inspect(cmd, **kwargs):
		assert cmd[1:4] == ["buildx", "imagetools", "inspect"]
		return subprocess.CompletedProcess(cmd, 1, stderr=error)

	monkeypatch.setattr(subprocess, "run", inspect)
	with pytest.raises(SystemExit, match=error):
		docker.publish_variant(
			get_variant("v15-mariadb11"), "test", Release("v15.131.0", "v15.129.1", "v15.64.13")
		)


def test_failed_restore_does_not_publish(monkeypatch):
	def fail_restore(*args, **kwargs):
		raise RuntimeError("restore failed")

	monkeypatch.setattr(docker, "registry_has", lambda reference: False)
	monkeypatch.setattr(docker, "build_variant", lambda *args, **kwargs: None)
	monkeypatch.setattr(docker, "smoke_variant", fail_restore)
	monkeypatch.setattr(
		docker, "execute", lambda *args, **kwargs: pytest.fail("unexpected push")
	)
	with pytest.raises(RuntimeError, match="restore failed"):
		docker.publish_variant(
			get_variant("v15-mariadb11"), "test", Release("v15.131.0", "v15.129.1", "v15.64.13")
		)


def test_publish_dry_run_retags_when_the_release_exists(monkeypatch, capsys):
	monkeypatch.setattr(
		"test_utils.image.cli.resolve_release",
		lambda major: Release("v15.131.0", "v15.129.1", "v15.64.13"),
	)
	monkeypatch.setattr("test_utils.image.docker.registry_has", lambda reference: True)

	assert main(["publish", "v15-mariadb11", "--dry-run"]) == 0

	output = capsys.readouterr().out
	assert "imagetools" in output
	assert "create" in output
	assert "ghcr.io/agritheory/test_utils:v15-mariadb11" in output
	assert "ghcr.io/agritheory/test_utils:v15.131.0-mariadb11" in output
	assert "buildx build" not in output


def test_publish_dry_run_builds_when_the_release_is_missing(monkeypatch, capsys):
	monkeypatch.setattr(
		"test_utils.image.cli.resolve_release",
		lambda major: Release("v15.131.0", "v15.129.1", "v15.64.13"),
	)
	monkeypatch.setattr("test_utils.image.docker.registry_has", lambda reference: False)

	assert main(["publish", "v15-mariadb11", "--dry-run"]) == 0

	output = capsys.readouterr().out
	assert "buildx build" in output
	assert "--target bench" in output
	assert "--target final" in output
	assert (
		output.index("list-apps") < output.index("docker push") < output.index("imagetools")
	)
	assert "ghcr.io/agritheory/test_utils:v15-mariadb11" in output
	assert "ghcr.io/agritheory/test_utils:v15.131.0-mariadb11" in output
	assert "ERPNEXT_TAG=v15.129.1" in output
	assert "HRMS_TAG=v15.64.13" in output
	assert "buildcache-v15-mariadb11" in output
	tag = immutable_tag(
		get_variant("v15-mariadb11"), Release("v15.131.0", "v15.129.1", "v15.64.13")
	)
	assert f"IMAGE_TAG={tag}" in output
	assert f"docker push ghcr.io/agritheory/test_utils:{tag}" in output
