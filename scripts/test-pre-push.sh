#!/usr/bin/env bash
# Exercise the hook against disposable local commits without pushing.
set -euo pipefail
hook="$PWD/scripts/pre-push"
stage=$(mktemp -d "${TMPDIR:-/tmp}/drpc-hook-test.XXXXXXXX")
trap 'rm -rf "$stage"' EXIT
cd "$stage"
git init -q
git config user.name test
git config commit.gpgsign false
git config user.email test@example.invalid
git commit -qm empty --allow-empty
empty=$(git rev-parse HEAD)
mkdir scripts
echo original > fixture
cat > scripts/check.sh <<'CHECK'
#!/bin/sh
set -eu
test "$(cat fixture)" = original
echo check >> "$LOG"
CHECK
printf '%s\n' '#!/bin/sh' 'echo soak >> "$LOG"' > scripts/soak.sh
chmod +x scripts/*.sh
git add fixture scripts
git commit -qm scripts
tip=$(git rev-parse HEAD)
export LOG="$PWD/log"
touch "$LOG"
echo "HEAD@{1 second ago} $tip refs/heads/test $empty" | "$hook"
test "$(cat "$LOG")" = $'check\nsoak'
echo "fixture export-ignore" > .git/info/attributes
echo "HEAD $tip refs/heads/test $empty" | "$hook"
git replace "$empty" "$tip"
if echo "old $empty refs/heads/test $tip" | "$hook" 2> failure; then
    echo "replacement hid missing scripts" >&2
    exit 1
fi
grep -q "lacks the executable check or soak script" failure
test "$(cat "$LOG")" = $'check\nsoak\ncheck\nsoak'
