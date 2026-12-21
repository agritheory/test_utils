"""Docker commands for building, snapshotting, and publishing a bench image."""

import hashlib
import json
import shlex
import shutil
import subprocess
import tempfile
from dataclasses import asdict
from pathlib import Path

from test_utils.image.resolve import Release
from test_utils.image.variants import Variant

CONTEXT_FILES = (
	"Dockerfile",
	"build-bench.sh",
	"prepare.sh",
	"bench-wrapper.sh",
	".dockerignore",
)
PLATFORM = "linux/amd64"


def context_dir() -> Path:
	return Path(__file__).resolve().parent / "context"


def immutable_tag(variant: Variant, release: Release) -> str:
	"""Invalidate the published snapshot when the recipe or any app tag changes."""
	inputs = {
		"platform": PLATFORM,
		"variant": asdict(variant),
		"release": asdict(release),
		"context": {
			name: hashlib.sha256((context_dir() / name).read_bytes()).hexdigest()
			for name in CONTEXT_FILES
		},
	}
	revision = hashlib.sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest()[:16]
	return f"{release.frappe}-{variant.suffix}-{revision}"


def execute(argv: list[str], dry_run: bool = False) -> None:
	if dry_run:
		print(shlex.join(argv))
		return
	subprocess.run(argv, check=True)


def registry_has(reference: str) -> bool:
	result = subprocess.run(
		["docker", "buildx", "imagetools", "inspect", reference],
		capture_output=True,
		text=True,
	)
	if result.returncode == 0:
		return True
	# Only a missing manifest is a cache miss. Auth and network errors must
	# stop publication before we rebuild an existing immutable tag.
	error = result.stderr.strip()
	if error.endswith(f"{reference}: not found") or "manifest unknown" in error.lower():
		return False
	raise SystemExit(f"Could not inspect {reference} (exit {result.returncode}): {error}")


def buildx_build(
	context: Path,
	variant: Variant,
	release: Release,
	target: str,
	tags: list[str],
	load: bool = False,
	push: bool = False,
	cache_ref: str | None = None,
) -> list[str]:
	command = [
		"docker",
		"buildx",
		"build",
		"--file",
		str(context / "Dockerfile"),
		"--target",
		target,
		"--platform",
		PLATFORM,
	]
	for key, value in (
		("BASE_IMAGE", variant.base_image),
		("FRAPPE_TAG", release.frappe),
		("ERPNEXT_TAG", release.erpnext),
		("HRMS_TAG", release.hrms),
		("PYTHON_VERSION", variant.python),
		("NODE_VERSION", variant.node),
		("DB", variant.db),
		("SETUP_CHROME", variant.setup_chrome),
	):
		command.extend(["--build-arg", f"{key}={value}"])
	if target == "final":
		command.extend(["--build-arg", f"IMAGE_TAG={immutable_tag(variant, release)}"])
	for tag in tags:
		command.extend(["--tag", tag])
	if load:
		command.append("--load")
	if push:
		command.append("--push")
	if cache_ref:
		command.extend(
			[
				"--cache-from",
				f"type=registry,ref={cache_ref}",
				"--cache-to",
				f"type=registry,ref={cache_ref},mode=max",
			]
		)
	command.append(str(context))
	return command


def stage_context(snapshot: Path | None) -> Path:
	staged = Path(tempfile.mkdtemp(prefix="bench-image-"))
	source = context_dir()
	for name in CONTEXT_FILES:
		shutil.copy2(source / name, staged / name)
	if snapshot is not None:
		shutil.copytree(snapshot, staged / "snapshot")
	return staged


def database_run(name: str, network: str, variant: Variant) -> list[str]:
	if variant.db == "postgres":
		return [
			"docker",
			"run",
			"-d",
			"--name",
			name,
			"--network",
			network,
			"-e",
			"POSTGRES_PASSWORD=root",
			variant.db_image,
		]
	return [
		"docker",
		"run",
		"-d",
		"--name",
		name,
		"--network",
		network,
		"-e",
		"MARIADB_ROOT_PASSWORD=root",
		variant.db_image,
		"--character-set-server=utf8mb4",
		"--collation-server=utf8mb4_unicode_ci",
	]


def take_snapshot(
	variant: Variant, image: str, snapshot_dir: Path, dry_run: bool
) -> None:
	network = f"bench-snapshot-{variant.name}"
	container = f"bench-snapshot-db-{variant.name}"
	snapshot_dir.mkdir(parents=True, exist_ok=True)
	setup = [
		["docker", "network", "create", network],
		database_run(container, network, variant),
	]
	dump = [
		"docker",
		"run",
		"--rm",
		"--network",
		network,
		"-e",
		"DUMP_ONLY=1",
		"-e",
		f"DB_HOST={container}",
		"-e",
		f"DB_PORT={variant.db_port()}",
		"-e",
		"DB_ROOT_PASSWORD=root",
		"-v",
		f"{snapshot_dir}:/snapshot",
		image,
		"/opt/bench/ci/prepare.sh",
	]
	cleanup = [
		["docker", "rm", "-f", container],
		["docker", "network", "rm", network],
	]
	if dry_run:
		for command in setup + [dump] + cleanup:
			execute(command, dry_run=True)
		return
	try:
		for command in setup:
			execute(command)
		execute(dump)
	finally:
		for command in cleanup:
			subprocess.run(command, check=False)


def build_variant(
	variant: Variant,
	release: Release,
	image: str,
	cache_ref: str | None = None,
	dry_run: bool = False,
) -> None:
	"""Build the bench target, snapshot the site, then build the final image."""
	bench_tag = f"bench:{variant.name}"
	bench_context = stage_context(None)
	snapshot_dir = Path(tempfile.mkdtemp(prefix="bench-snapshot-"))
	try:
		execute(
			buildx_build(
				bench_context,
				variant,
				release,
				target="bench",
				tags=[bench_tag],
				load=True,
				cache_ref=cache_ref,
			),
			dry_run=dry_run,
		)
		take_snapshot(variant, bench_tag, snapshot_dir, dry_run=dry_run)
		final_context = stage_context(snapshot_dir)
		try:
			execute(
				buildx_build(
					final_context,
					variant,
					release,
					target="final",
					tags=[image],
					load=True,
					cache_ref=cache_ref,
				),
				dry_run=dry_run,
			)
		finally:
			shutil.rmtree(final_context, ignore_errors=True)
	finally:
		shutil.rmtree(bench_context, ignore_errors=True)
		shutil.rmtree(snapshot_dir, ignore_errors=True)


def smoke_variant(variant: Variant, image: str, dry_run: bool = False) -> None:
	network = f"bench-smoke-{variant.name}"
	database = f"bench-smoke-db-{variant.name}"
	redis = f"bench-smoke-redis-{variant.name}"
	setup = [
		["docker", "network", "create", network],
		database_run(database, network, variant),
		["docker", "run", "-d", "--name", redis, "--network", network, "redis:7"],
	]
	run = [
		"docker",
		"run",
		"--rm",
		"--network",
		network,
		"-e",
		f"DB_HOST={database}",
		"-e",
		f"DB_PORT={variant.db_port()}",
		"-e",
		"DB_ROOT_PASSWORD=root",
		"-e",
		f"FRAPPE_REDIS_CACHE=redis://{redis}:6379",
		"-e",
		f"FRAPPE_REDIS_QUEUE=redis://{redis}:6379",
		image,
		"bash",
		"-c",
		"/opt/bench/ci/prepare.sh >&2 && bench --site test_site list-apps",
	]
	cleanup = [
		["docker", "rm", "-f", database],
		["docker", "rm", "-f", redis],
		["docker", "network", "rm", network],
	]
	if dry_run:
		for command in setup + [run] + cleanup:
			execute(command, dry_run=True)
		return
	try:
		for command in setup:
			execute(command)
		completed = subprocess.run(run, check=True, stdout=subprocess.PIPE, text=True)
	finally:
		for command in cleanup:
			subprocess.run(command, check=False)
	output = completed.stdout
	installed = {line.split()[0] for line in output.splitlines() if line.strip()}
	missing = [app for app in variant.site_apps if app not in installed]
	if missing:
		raise SystemExit(f"test_site is missing apps: {', '.join(missing)}\n{output}")
	print(output, end="" if output.endswith("\n") else "\n")


def publish_variant(
	variant: Variant,
	repository: str,
	release: Release,
	dry_run: bool = False,
) -> None:
	immutable = f"{repository}:{immutable_tag(variant, release)}"
	floating = f"{repository}:{variant.name}"
	if not registry_has(immutable):
		build_variant(
			variant,
			release,
			image=immutable,
			cache_ref=f"{repository}:buildcache-{variant.name}",
			dry_run=dry_run,
		)
		smoke_variant(variant, immutable, dry_run=dry_run)
		execute(["docker", "push", immutable], dry_run=dry_run)
	execute(
		["docker", "buildx", "imagetools", "create", "-t", floating, immutable],
		dry_run=dry_run,
	)
