#!/bin/sh
# Pushes pgdog-guest-rootfs:<base_short>-<pgdog_short> (with optional -<attempt> suffix).
# It holds the push credential, so it runs nothing that the build made, and never moves an existing tag.
set -eu
export PATH=/busybox:/ko-app HOME=/tmp
REPO=forgejo.prove-it.int.sparelabs.ca/prove-it-target-images
die() { echo "FAILED: $*" >&2; exit 1; }

[ -s /registry/config.json ] || die "the Secret prove-it-target-images-push is missing"
echo "$ATTEMPT" | grep -qxE '[1-9][0-9]?' || die "'$ATTEMPT' is not an attempt"
BASE_SHORT=$(printf '%s' "$BASE_TAG" | cut -c1-8)
PGDOG_SHORT=$(printf '%s' "$PGDOG_COMMIT" | cut -c1-8)
[ "$ATTEMPT" = 1 ] && SUFFIX= || SUFFIX=-$ATTEMPT

[ -z "$(find /build/out ! -type d ! -type f)" ] || die "the build output has links or special files"

name=pgdog-guest-rootfs
tag="${BASE_SHORT}-${PGDOG_SHORT}${SUFFIX}"
want=$(cat "/build/out/$name.digest")
echo "$want" | grep -qxE 'sha256:[0-9a-f]{64}' || die "'$want' is not a digest"

push_once() {
  # A failed listing must not look like a missing tag, except a brand-new repo (404 / NAME_UNKNOWN).
  if ! crane ls "$REPO/$name" >/tmp/tags 2>/tmp/tags.err; then
    if grep -qiE 'NAME_UNKNOWN|NOT_FOUND|404|repository name not known' /tmp/tags.err; then
      : >/tmp/tags
    else
      cat /tmp/tags.err >&2
      return 1
    fi
  fi
  if ! grep -qxF "$tag" /tmp/tags; then
    crane push "/build/out/$name" "$REPO/$name:$tag" || return 1
  fi
  pushed=$(crane digest "$REPO/$name:$tag") || return 1
}

rm -f /tmp/images /tmp/tags /tmp/tags.err
for try in 1 2 3 4; do
  if push_once; then
    # Another build of this commit has other bytes. The tag stays with the first.
    [ "$pushed" = "$want" ] || die "$name:$tag already exists as $pushed, and this build is $want"
    printf '%s\n' "$REPO/$name:$tag@$pushed" >/tmp/images
    echo "$REPO/$name:$tag@$pushed"
    exit 0
  fi
  echo "$name: try $try failed" >&2
  # Forgejo has refused large pushes for a while before
  sleep 45
done
exit 2
