"""Resolve the Frappe, ERPNext, and HRMS tags baked into a bench image.

The three apps do not share a version number. A release is the newest stable
frappe tag that has an ERPNext tag and an HRMS tag published within one
calendar day of it.
"""

import json
import os
import re
import urllib.request
from dataclasses import dataclass
from datetime import date

REPOS = ("frappe", "erpnext", "hrms")
SAME_RELEASE_DAYS = 1
RELEASE_PAGES = 4


@dataclass(frozen=True)
class Release:
	frappe: str
	erpnext: str
	hrms: str


def version_key(tag: str) -> tuple[int, ...]:
	return tuple(int(part) for part in tag.lstrip("v").split("."))


def parse_release_page(payload: list[dict], major: str) -> list[tuple[date, str]]:
	"""Keep stable vMAJOR.MINOR.PATCH releases and the day each one was published."""
	pattern = re.compile(rf"^v{re.escape(major)}\.[0-9]+\.[0-9]+$")
	found = []
	for release in payload:
		if release.get("draft") or release.get("prerelease"):
			continue
		tag = release.get("tag_name") or ""
		if not pattern.fullmatch(tag):
			continue
		published = date.fromisoformat(release["published_at"][:10])
		found.append((published, tag))
	return found


def closest_tag(
	rows: list[tuple[date, str]], published: date, window_days: int
) -> str | None:
	"""Highest tag on the day nearest ``published``, inside the window."""
	candidates = []
	for day, tag in rows:
		distance = abs((day - published).days)
		if distance <= window_days:
			candidates.append((distance, day, tag))
	if not candidates:
		return None
	candidates.sort(
		key=lambda item: (
			item[0],
			-item[1].toordinal(),
			tuple(-part for part in version_key(item[2])),
		)
	)
	return candidates[0][2]


def match_release(
	releases: dict[str, list[tuple[date, str]]],
	window_days: int = SAME_RELEASE_DAYS,
) -> Release | None:
	"""Newest frappe release whose date the other two apps also published."""
	frappe_rows = sorted(
		releases.get("frappe", []),
		key=lambda row: (row[0].toordinal(), version_key(row[1])),
		reverse=True,
	)
	for published, frappe_tag in frappe_rows:
		erpnext = closest_tag(releases.get("erpnext", []), published, window_days)
		hrms = closest_tag(releases.get("hrms", []), published, window_days)
		if erpnext and hrms:
			return Release(frappe=frappe_tag, erpnext=erpnext, hrms=hrms)
	return None


def github_headers() -> dict[str, str]:
	headers = {
		"Accept": "application/vnd.github+json",
		"User-Agent": "test-utils-image",
		"X-GitHub-Api-Version": "2022-11-28",
	}
	token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
	if token:
		headers["Authorization"] = f"Bearer {token}"
	return headers


def next_link(header: str) -> str | None:
	for part in header.split(","):
		if 'rel="next"' in part:
			start = part.find("<") + 1
			end = part.find(">")
			if start > 0 and end > start:
				return part[start:end]
	return None


def fetch_releases(repo: str, major: str) -> list[tuple[date, str]]:
	found: list[tuple[date, str]] = []
	url = f"https://api.github.com/repos/frappe/{repo}/releases?per_page=100"
	for _ in range(RELEASE_PAGES):
		request = urllib.request.Request(url, headers=github_headers())
		with urllib.request.urlopen(request, timeout=60) as response:
			payload = json.load(response)
			link = response.headers.get("Link", "")
		found.extend(parse_release_page(payload, major))
		url = next_link(link)
		if not url:
			break
	return found


def resolve_release(major: str) -> Release:
	releases = {repo: fetch_releases(repo, major) for repo in REPOS}
	matched = match_release(releases)
	if matched is None:
		raise SystemExit(
			f"No v{major} frappe release has ERPNext and HRMS published within "
			f"{SAME_RELEASE_DAYS} day"
		)
	return matched
