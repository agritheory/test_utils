"""The bench images this package publishes."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Variant:
	name: str
	major: str
	db: str
	base_image: str
	python: str
	node: str
	db_image: str
	setup_chrome: str
	suffix: str
	site_apps: tuple[str, ...]
	planned: str | None = None

	def immutable_tag(self, frappe_tag: str) -> str:
		return f"{frappe_tag}-{self.suffix}"

	def db_port(self) -> str:
		return "5432" if self.db == "postgres" else "3306"


VARIANTS = (
	Variant(
		name="v15-mariadb11",
		major="15",
		db="mariadb",
		base_image="ubuntu:24.04",
		python="3.13",
		node="20",
		db_image="mariadb:11.8",
		setup_chrome="0",
		suffix="mariadb11",
		site_apps=("frappe", "erpnext", "hrms"),
	),
	Variant(
		name="v16-mariadb11",
		major="16",
		db="mariadb",
		base_image="ubuntu:26.04",
		python="3.14",
		node="24",
		db_image="mariadb:11.8",
		setup_chrome="1",
		suffix="mariadb11",
		site_apps=("frappe", "erpnext", "hrms"),
	),
	Variant(
		name="v16postgres18",
		major="16",
		db="postgres",
		base_image="ubuntu:26.04",
		python="3.14",
		node="24",
		db_image="postgres:18",
		setup_chrome="1",
		suffix="postgres18",
		site_apps=("frappe",),
		# HRMS does not install on Postgres yet. Drop `planned` to publish this image.
		planned="HRMS does not install on Postgres yet",
	),
)


def published() -> tuple[Variant, ...]:
	return tuple(variant for variant in VARIANTS if not variant.planned)


def get_variant(name: str) -> Variant:
	for variant in VARIANTS:
		if variant.name == name:
			return variant
	known = ", ".join(variant.name for variant in VARIANTS)
	raise SystemExit(f"Unknown variant {name}. Choose from {known}")


def matrix() -> dict:
	"""GitHub Actions strategy.matrix value."""
	return {"include": [{"variant": variant.name} for variant in published()]}
