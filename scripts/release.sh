#!/usr/bin/env bash
# Cut a release on main: bump __version__, commit, tag vX.Y.Z and push.
# The tag's workflow (.github/workflows/production.yml) runs CI and then fast-forwards
# `production` to the tagged commit. The release commit carries the `press-deploy`
# marker, so Frappe Cloud auto-deploys a bench whose tracked branch tip is that commit.
set -euo pipefail

VERSION_FILE="frappe_s3_attachment/__init__.py"
PART="${1:-}"
[ "$PART" = minor ] || [ "$PART" = major ] || { echo "Usage: $0 <minor|major>" >&2; exit 1; }

[ -z "$(git status --porcelain)" ] || { echo "Aborted: working tree not clean." >&2; exit 1; }
git checkout main
git fetch origin main
git merge --ff-only origin/main
# only what is on GitHub's main: no local commits ride along, a failed run is reset first
[ "$(git rev-parse HEAD)" = "$(git rev-parse origin/main)" ] ||
	{ echo "Aborted: local main has commits that are not on origin/main." >&2; exit 1; }

current="$(sed -nE "s/^__version__ = '([0-9]+\.[0-9]+\.[0-9]+)'$/\1/p" "$VERSION_FILE")"
[ -n "$current" ] || { echo "No __version__ found in $VERSION_FILE." >&2; exit 1; }
IFS=. read -r major minor _ <<<"$current"
if [ "$PART" = minor ]; then version="$major.$((minor + 1)).0"; else version="$((major + 1)).0.0"; fi
perl -pi -e "s/^__version__ = '\Q$current\E'\$/__version__ = '$version'/" "$VERSION_FILE"

git add "$VERSION_FILE"
git commit -m "release: v$version"$'\n\n'"press-deploy"
git tag -a "v$version" -m "v$version"
# atomic: a tag whose main push is rejected would still deploy
git push --atomic origin main "refs/tags/v$version"
echo "Released v$version. CI runs on the tag, then fast-forwards production to it."
