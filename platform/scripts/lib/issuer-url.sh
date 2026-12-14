#!/usr/bin/env bash
# The identity issuer URL rule shared by the realm scripts (stardelt/stardelt#3630).
#
#   . scripts/lib/issuer-url.sh
#
# Not a program: `source` it. `issuer_is_https_or_cluster_url <url>` returns 0 when
# the URL is `https://` with a host, or plain `http://` whose host (trailing dot
# stripped, case-insensitive) is loopback or a Kubernetes Service DNS name in the
# cluster domain (`*.svc.cluster.local`) — the issuer an ingress-off platform
# publishes (`http://keycloak.<namespace>.svc.cluster.local:8080/realms/stardelt`).
# It mirrors `allows_plain_http` in nova/backend/src/auth.rs. Anything else
# (including a malformed URL) returns 1.

issuer_is_https_or_cluster_url() {
  local url="${1:-}"
  local scheme rest authority hostport host host_lc

  [ -n "$url" ] || return 1
  case "$url" in
    *[[:space:]]*|*'"'*|*"'"*|*\\*) return 1 ;;
  esac

  [[ "$url" =~ ^([A-Za-z][A-Za-z0-9+.-]*)://(.*)$ ]] || return 1
  scheme="${BASH_REMATCH[1],,}"
  rest="${BASH_REMATCH[2]}"
  [ -n "$rest" ] || return 1

  authority="${rest%%[/?#]*}"
  [ -n "$authority" ] || return 1

  # The host follows the last `@` when the URL carries userinfo.
  hostport="${authority##*@}"
  [ -n "$hostport" ] || return 1

  case "$hostport" in
    \[*)
      [[ "$hostport" =~ ^\[([0-9A-Fa-f:.]+)\](:[0-9]+)?$ ]] || return 1
      host="${BASH_REMATCH[1]}"
      ;;
    *)
      [[ "$hostport" =~ ^([A-Za-z0-9._-]+)(:[0-9]+)?$ ]] || return 1
      host="${BASH_REMATCH[1]}"
      case "$host" in
        .*|*..*) return 1 ;;
      esac
      # Strip one trailing DNS root dot.
      host="${host%.}"
      [ -n "$host" ] || return 1
      ;;
  esac
  host_lc="${host,,}"

  case "$scheme" in
    https)
      return 0
      ;;
    http)
      case "$host_lc" in
        localhost|127.0.0.1|::1|*.svc.cluster.local) return 0 ;;
      esac
      ;;
  esac
  return 1
}
