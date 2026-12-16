import json
from pathlib import Path

from test_utils.image.cli import main
from test_utils.image.docker import buildx_build
from test_utils.image.resolve import highest_common, parse_tag_names
from test_utils.image.variants import get_variant


def test_parse_drops_peel_duplicates_and_prereleases():
	lines = [
		"aaa refs/tags/v15.1.0",
		"bbb refs/tags/v15.1.0^{}",
		"ccc refs/tags/v15.2.0-rc.1",
		"ddd refs/tags/v15.2.0",
		"eee refs/tags/v16.0.0",
	]
	assert parse_tag_names(lines, "15") == {"v15.1.0", "v15.2.0"}


def test_highest_common_tag_is_numeric():
	shared = highest_common(
		[
			{"v15.9.0", "v15.10.0", "v15.64.0"},
			{"v15.10.0", "v15.64.0"},
			{"v15.64.0", "v15.64.1"},
		]
	)
	assert shared == "v15.64.0"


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
		"v15-mariadb11": ("ubuntu:24.04", "3.13", "20", "mariadb", "0", "bench"),
		"v16-mariadb11": ("ubuntu:26.04", "3.14", "24", "mariadb", "1", "bench"),
		"v16postgres18": ("ubuntu:26.04", "3.14", "24", "postgres", "1", "final"),
	}
	for name, (base, python, node, db, chrome, target) in expected.items():
		variant = get_variant(name)
		command = buildx_build(
			Path("/ctx"),
			variant,
			frappe_tag="v15.64.0",
			target=target,
			tags=[f"bench:{name}"],
			load=target == "bench",
			push=target == "final",
		)
		text = " ".join(command)
		assert f"BASE_IMAGE={base}" in text
		assert f"PYTHON_VERSION={python}" in text
		assert f"NODE_VERSION={node}" in text
		assert f"DB={db}" in text
		assert f"SETUP_CHROME={chrome}" in text
		assert command[command.index("--target") + 1] == target


def test_publish_dry_run_retags_when_the_release_exists(monkeypatch, capsys):
	monkeypatch.setattr(
		"test_utils.image.cli.resolve_frappe_tag", lambda major: "v15.64.0"
	)
	monkeypatch.setattr("test_utils.image.docker.registry_has", lambda reference: True)

	assert main(["publish", "v15-mariadb11", "--dry-run"]) == 0

	output = capsys.readouterr().out
	assert "imagetools" in output
	assert "create" in output
	assert "ghcr.io/agritheory/test_utils:v15-mariadb11" in output
	assert "ghcr.io/agritheory/test_utils:v15.64.0-mariadb11" in output
	assert "buildx build" not in output


def test_publish_dry_run_builds_when_the_release_is_missing(monkeypatch, capsys):
	monkeypatch.setattr(
		"test_utils.image.cli.resolve_frappe_tag", lambda major: "v15.64.0"
	)
	monkeypatch.setattr("test_utils.image.docker.registry_has", lambda reference: False)

	assert main(["publish", "v15-mariadb11", "--dry-run"]) == 0

	output = capsys.readouterr().out
	assert "buildx build" in output
	assert "--target bench" in output
	assert "--target final" in output
	assert "--push" in output
	assert "ghcr.io/agritheory/test_utils:v15-mariadb11" in output
	assert "ghcr.io/agritheory/test_utils:v15.64.0-mariadb11" in output
	assert "buildcache-v15-mariadb11" in output
	assert "imagetools" not in output
