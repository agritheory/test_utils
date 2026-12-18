import os
import sys

from test_utils.pre_commit.track_overrides import check_tracked_methods, print_diff


def main(argv):
	directory = argv[1] if len(argv) > 1 else "."
	base_branch = os.getenv("GITHUB_BASE_REF") or os.getenv("BASE_BRANCH") or "develop"
	changed_methods, unverified = check_tracked_methods(directory, base_branch)
	for change in changed_methods:
		print(change["title"])
		print_diff(change["diff"], color=False)
		print("")
	for message in unverified:
		print(message)
	if changed_methods:
		return 1
	if unverified:
		return 2
	return 0


if __name__ == "__main__":
	sys.exit(main(sys.argv))
