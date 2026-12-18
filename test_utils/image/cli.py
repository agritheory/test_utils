"""CLI: ``image`` — build, smoke-test, and publish test_utils bench images."""

import argparse
import json

from test_utils.image.docker import (
	build_variant,
	immutable_tag,
	publish_variant,
	smoke_variant,
)
from test_utils.image.resolve import Release, resolve_release
from test_utils.image.variants import VARIANTS, get_variant, matrix, published

DEFAULT_REPOSITORY = "ghcr.io/agritheory/test_utils"


def cmd_variants(args: argparse.Namespace) -> int:
	if args.json:
		print(json.dumps(matrix()))
		return 0
	for variant in VARIANTS:
		if variant.planned:
			print(f"{variant.name} planned: {variant.planned}")
		else:
			print(variant.name)
	return 0


def release_for(args: argparse.Namespace, major: str) -> Release:
	release = resolve_release(major)
	return Release(
		frappe=args.frappe_tag or release.frappe,
		erpnext=args.erpnext_tag or release.erpnext,
		hrms=args.hrms_tag or release.hrms,
	)


def cmd_resolve(args: argparse.Namespace) -> int:
	variant = get_variant(args.variant)
	release = resolve_release(variant.major)
	print(f"frappe {release.frappe}")
	print(f"erpnext {release.erpnext}")
	print(f"hrms {release.hrms}")
	print(immutable_tag(variant, release))
	return 0


def cmd_build(args: argparse.Namespace) -> int:
	variant = get_variant(args.variant)
	release = release_for(args, variant.major)
	image = args.image or f"test_utils:{variant.name}-local"
	build_variant(variant, release, image=image, cache_ref=args.cache_ref)
	return 0


def cmd_smoke(args: argparse.Namespace) -> int:
	variant = get_variant(args.variant)
	image = args.image or f"test_utils:{variant.name}-local"
	smoke_variant(variant, image)
	return 0


def cmd_publish(args: argparse.Namespace) -> int:
	variant = get_variant(args.variant)
	release = resolve_release(variant.major)
	publish_variant(variant, args.repository, release, dry_run=args.dry_run)
	return 0


def main(argv: list[str] | None = None) -> int:
	parser = argparse.ArgumentParser(
		prog="image",
		description="Build and publish test_utils bench images",
	)
	sub = parser.add_subparsers(dest="cmd", required=True)

	variants = sub.add_parser("variants", help="List image variants")
	variants.add_argument(
		"--json",
		action="store_true",
		help="Print the GitHub Actions matrix",
	)
	variants.set_defaults(func=cmd_variants)

	resolve = sub.add_parser("resolve", help="Print the Frappe tag for a variant")
	names = [variant.name for variant in published()]
	resolve.add_argument("variant", choices=names)
	resolve.set_defaults(func=cmd_resolve)

	build = sub.add_parser("build", help="Build an image and load it locally")
	build.add_argument("variant", choices=names)
	build.add_argument("--frappe-tag", help="Frappe release to bake in")
	build.add_argument("--erpnext-tag", help="ERPNext release to bake in")
	build.add_argument("--hrms-tag", help="HRMS release to bake in")
	build.add_argument("--image", help="Local image name to load")
	build.add_argument("--cache-ref", help="Registry cache reference")
	build.set_defaults(func=cmd_build)

	smoke = sub.add_parser("smoke", help="Restore test_site and list its apps")
	smoke.add_argument("variant", choices=names)
	smoke.add_argument("--image", help="Local image name to run")
	smoke.set_defaults(func=cmd_smoke)

	publish = sub.add_parser("publish", help="Push the floating and immutable tags")
	publish.add_argument("variant", choices=names)
	publish.add_argument("--repository", default=DEFAULT_REPOSITORY)
	publish.add_argument(
		"--dry-run",
		action="store_true",
		help="Print the docker commands without running them",
	)
	publish.set_defaults(func=cmd_publish)

	args = parser.parse_args(argv)
	return args.func(args)
