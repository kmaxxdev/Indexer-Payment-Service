#!/bin/sh
# Dragonfly with the panel's ACL users (/data/users.acl, written by ACL SAVE). ACL SAVE also writes the
# `default` user, and on boot that saved entry beats --requirepass: a changed HUB_DRAGONFLY_PASSWORD would
# lock the indexers out, and an aclfile WITHOUT `default` (other users only) lets any password in. So the
# `default` line is rewritten from the current password before every start.
umask 077
f=/data/users.acl
if [ -s "$f" ]; then
  h=$(printf %s "$DRAGONFLY_PASSWORD" | sha256sum | cut -d' ' -f1)
  { printf 'USER default ON #%s ~* &* +@all $all\n' "$h"; grep -v '^USER default ' "$f"; } > "$f.new" && mv "$f.new" "$f"
fi
exec entrypoint.sh dragonfly --logtostderr "$@"
