#!/bin/sh
# Starts a hub component with the env overlay the panel keeps for it (docs/PLAN.md, "Wrapper
# protocol"): the compose env is the default, the panel's mode + overrides go on top, and a
# switched-off component waits here instead of running. Works with busybox sh/wget (indexer and
# observer images) and with bash/GNU wget (the TRON node image).
#
#   with-config.sh <command> [args...]
#
# Env: HUB_COMPONENT (required to ask the panel), HUB_PANEL_URL (default http://panel:8081),
# HUB_INTERNAL_TOKEN, HUB_REQUIRE_PANEL (1 = never start without the panel's answer: the indexers,
# whose tenants exist only in the panel; started on the compose env alone they would move their
# cursors with no tenants and skip deposits).
set -u

HUB_PANEL_URL="${HUB_PANEL_URL:-http://panel:8081}"
COMPOSE_DISABLED="${HUB_DISABLED:-}"   # the compose default (1 = off until switched on in the panel)
OVERLAY="${TMPDIR:-/tmp}/hub-overlay.sh"

hlog() { echo "[hub] $*" >&2; }

# 0 = got an overlay (sourced), 1 = the panel did not answer usefully.
fetch_overlay() {
  rm -f "$OVERLAY.part"
  wget -q -T 10 -O "$OVERLAY.part" --header "X-Hub-Token: ${HUB_INTERNAL_TOKEN:-}" \
    "$HUB_PANEL_URL/internal/env/$HUB_COMPONENT" 2>/dev/null || return 1
  # Only `export KEY='…'`, `unset KEY` and comments are accepted; anything else means the
  # answer is not ours (or is corrupt), so it is not sourced.
  if grep -qvE "^(export [A-Z_][A-Z0-9_]*='([^']|'\\\\'')*'|unset [A-Z_][A-Z0-9_]*|#.*|)$" "$OVERLAY.part"; then
    hlog "the panel answered something that is not an env overlay; ignoring it"
    return 1
  fi
  mv "$OVERLAY.part" "$OVERLAY"
  # Back to the compose default before each overlay: the panel says nothing about the flag for a
  # component it has no state for, and an earlier overlay must not stick.
  if [ -n "$COMPOSE_DISABLED" ]; then export HUB_DISABLED="$COMPOSE_DISABLED"; else unset HUB_DISABLED; fi
  # shellcheck disable=SC1090
  . "$OVERLAY"
  return 0
}

if [ -z "${HUB_COMPONENT:-}" ]; then
  hlog "HUB_COMPONENT is not set: starting on the compose env"
  exec "$@"
fi

# While it waits the shell may be PID 1, which ignores a SIGTERM it has no trap for: `docker stop`
# would then sit out the whole grace period (300 s on the TRON node) on every redeploy. Sleeping in
# the background lets the trap fire at once; `exec` below drops it for the component itself.
trap 'exit 143' TERM INT
nap() { sleep "$1" & wait $!; }

# The checks run in a subshell so that overlays read while waiting never pile up in the env the
# component gets: only the overlay fetched right before exec is applied.
# 0 = switched off, 1 = switched on, 2 = no usable answer from the panel.
probe() {
  ( fetch_overlay || exit 2
    [ "${HUB_DISABLED:-}" = 1 ] && exit 0
    exit 1 )
}

waited=0
said_off=0
while :; do
  probe; st=$?
  if [ "$st" = 1 ]; then
    if fetch_overlay && [ "${HUB_DISABLED:-}" != 1 ]; then
      hlog "$HUB_COMPONENT: env overlay from the panel applied ($(grep -c '^export ' "$OVERLAY") set, $(grep -c '^unset ' "$OVERLAY") unset)"
      exec "$@"
    fi
    continue
  fi
  if [ "$st" = 0 ]; then
    [ "$said_off" = 1 ] || hlog "$HUB_COMPONENT is switched off in the panel; waiting (re-checking every 30 s)"
    said_off=1
    nap 30
    continue
  fi
  # no answer
  if [ "$waited" -lt 30 ]; then
    nap 5; waited=$((waited + 5)); continue
  fi
  if [ "${HUB_DISABLED:-}" = 1 ]; then
    [ "$said_off" = 1 ] || hlog "$HUB_COMPONENT is off by default and the panel does not answer; waiting (re-checking every 30 s)"
    said_off=1
    nap 30
    continue
  fi
  if [ "${HUB_REQUIRE_PANEL:-}" = 1 ]; then
    [ "$said_off" = 2 ] || hlog "$HUB_COMPONENT needs the panel (its tenants live there) and $HUB_PANEL_URL does not answer; waiting (re-checking every 30 s)"
    said_off=2
    nap 30
    continue
  fi
  hlog "$HUB_COMPONENT: the panel at $HUB_PANEL_URL did not answer for 30 s: starting on the compose env only"
  exec "$@"
done
