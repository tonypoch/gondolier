#!/usr/bin/env bash
set -euo pipefail

# Live End-to-End OIDC/SSO (PKCE + Dex + Consiglio RBAC) Test
# Runs inside the cluster (or directly if DOGANA_URL & Dex issuer are reachable)
# and verifies:
#   1. /auth/oidc/config reports enabled=true
#   2. Unauthenticated requests are rejected with 401
#   3. Full PKCE Authorization Code flow via Dex for admin@gondolier.local -> admin=true, GET /audit=200
#   4. POST /auth/logout with CSRF token revokes session -> subsequent GET /audit=401
#   5. Full PKCE Authorization Code flow via Dex for dev@gondolier.local -> admin=false, GET /applications=200, GET /audit=403

DOGANA_URL="${DOGANA_URL:-http://gondolier-dogana:7101}"
DEX_BASE="${DEX_BASE:-http://dex.gondolier.svc.cluster.local:5556}"

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT

oidc_login() {
  local email="$1"
  local password="$2"
  local cookie_jar="$3"

  rm -f "$cookie_jar"

  # Step A: Hit Dogana /auth/oidc/login -> capture state cookie + 302 Location to Dex /dex/auth
  local login_hdr="$WORK_DIR/login.hdr"
  curl -sS -D "$login_hdr" -c "$cookie_jar" -o /dev/null "$DOGANA_URL/auth/oidc/login"
  local auth_url
  auth_url="$(awk 'tolower($1)=="location:"{print $2}' "$login_hdr" | tr -d '\r')"
  if [[ -z "$auth_url" ]]; then
    echo "FAIL: no Location header from /auth/oidc/login" >&2
    cat "$login_hdr" >&2
    exit 1
  fi
  echo "  [PKCE] Redirect -> ${auth_url%%\?*} (code_challenge_method=S256)"
  echo "$auth_url" | grep -q "code_challenge_method=S256" || { echo "FAIL: missing PKCE S256 in $auth_url" >&2; exit 1; }

  # Step B: Follow Dex /dex/auth -> redirects to /dex/auth/local?req=... (or renders login form directly)
  local dex_hdr="$WORK_DIR/dex.hdr"
  local dex_body="$WORK_DIR/dex.html"
  curl -sS -L -D "$dex_hdr" -b "$cookie_jar" -c "$cookie_jar" -o "$dex_body" "$auth_url"

  # Extract form action (e.g. /dex/auth/local?req=...)
  local form_action
  form_action="$(grep -oE 'action="[^"]+"' "$dex_body" | head -n1 | sed -E 's/^action="(.*)"$/\1/' | sed 's/&amp;/\&/g')"
  if [[ -z "$form_action" ]]; then
    echo "FAIL: could not find Dex login form action" >&2
    cat "$dex_body" >&2
    exit 1
  fi
  if [[ "$form_action" == /* ]]; then
    form_action="${DEX_BASE}${form_action}"
  fi

  # Step C: Submit Dex staticPassword credentials -> capture redirect back to Dogana /auth/oidc/callback
  local post_hdr="$WORK_DIR/post.hdr"
  curl -sS -D "$post_hdr" -b "$cookie_jar" -c "$cookie_jar" -o /dev/null \
    --data-urlencode "login=$email" \
    --data-urlencode "password=$password" \
    "$form_action"

  local next_url
  next_url="$(awk 'tolower($1)=="location:"{print $2}' "$post_hdr" | tr -d '\r')"
  if [[ "$next_url" == /* ]]; then
    next_url="${DEX_BASE}${next_url}"
  fi

  # Follow any intermediate Dex approval redirect until we hit Dogana's /auth/oidc/callback
  local hops=0
  while [[ "$next_url" != *"/auth/oidc/callback"* && $hops -lt 5 ]]; do
    hops=$((hops + 1))
    curl -sS -D "$post_hdr" -b "$cookie_jar" -c "$cookie_jar" -o /dev/null "$next_url"
    next_url="$(awk 'tolower($1)=="location:"{print $2}' "$post_hdr" | tr -d '\r')"
    if [[ "$next_url" == /* ]]; then
      next_url="${DEX_BASE}${next_url}"
    fi
  done

  if [[ "$next_url" != *"/auth/oidc/callback"* ]]; then
    echo "FAIL: expected redirect to /auth/oidc/callback, got: $next_url" >&2
    exit 1
  fi

  # Step D: Complete callback on Dogana (exchanges code + PKCE verifier, verifies RS256 ID token, sets session+CSRF cookies)
  local cb_json
  cb_json="$(curl -sS -f -b "$cookie_jar" -c "$cookie_jar" -H "Accept: application/json" "$next_url")"
  echo "  [Callback] $cb_json"
}

echo "=== [1/5] Checking /auth/oidc/config ==="
CFG="$(curl -sS -f "$DOGANA_URL/auth/oidc/config")"
echo "$CFG"
echo "$CFG" | jq -e '.enabled == true and .providerType == "oidc"' >/dev/null

echo ""
echo "=== [2/5] Verifying Unauthenticated Request Rejected (401) ==="
UNAUTH_CODE="$(curl -s -o /dev/null -w '%{http_code}' "$DOGANA_URL/applications")"
echo "  GET /applications (unauthenticated) -> HTTP $UNAUTH_CODE"
[[ "$UNAUTH_CODE" == "401" ]] || { echo "FAIL: expected 401, got $UNAUTH_CODE" >&2; exit 1; }

echo ""
echo "=== [3/5] PKCE Login as Admin (admin@gondolier.local, groups=[admin,developers]) ==="
ADMIN_COOKIES="$WORK_DIR/admin.cookies"
oidc_login "admin@gondolier.local" "password" "$ADMIN_COOKIES"

ADMIN_USER="$(curl -sS -f -b "$ADMIN_COOKIES" "$DOGANA_URL/auth/user")"
echo "  GET /auth/user -> $ADMIN_USER"
echo "$ADMIN_USER" | jq -e '.username == "admin@gondolier.local" and .admin == true' >/dev/null

AUDIT_ADMIN_CODE="$(curl -s -o /dev/null -w '%{http_code}' -b "$ADMIN_COOKIES" "$DOGANA_URL/audit")"
echo "  GET /audit (admin) -> HTTP $AUDIT_ADMIN_CODE"
[[ "$AUDIT_ADMIN_CODE" == "200" ]] || { echo "FAIL: expected 200 for admin /audit, got $AUDIT_ADMIN_CODE" >&2; exit 1; }

echo ""
echo "=== [4/5] Verifying CSRF-Protected Logout & Session Revocation ==="
CSRF_TOKEN="$(awk '$6=="gondolier_csrf"{print $7}' "$ADMIN_COOKIES")"
LOGOUT_CODE="$(curl -s -o /dev/null -w '%{http_code}' -X POST -b "$ADMIN_COOKIES" -H "X-CSRF-Token: $CSRF_TOKEN" "$DOGANA_URL/auth/logout")"
echo "  POST /auth/logout -> HTTP $LOGOUT_CODE"
[[ "$LOGOUT_CODE" == "200" ]] || { echo "FAIL: expected 200 on logout, got $LOGOUT_CODE" >&2; exit 1; }

REVOKED_CODE="$(curl -s -o /dev/null -w '%{http_code}' -b "$ADMIN_COOKIES" "$DOGANA_URL/audit")"
echo "  GET /audit (revoked session cookie) -> HTTP $REVOKED_CODE"
[[ "$REVOKED_CODE" == "401" ]] || { echo "FAIL: expected 401 for revoked session, got $REVOKED_CODE" >&2; exit 1; }

echo ""
echo "=== [5/5] PKCE Login as Developer (dev@gondolier.local, groups=[developers]) & RBAC Check ==="
DEV_COOKIES="$WORK_DIR/dev.cookies"
oidc_login "dev@gondolier.local" "password" "$DEV_COOKIES"

DEV_USER="$(curl -sS -f -b "$DEV_COOKIES" "$DOGANA_URL/auth/user")"
echo "  GET /auth/user -> $DEV_USER"
echo "$DEV_USER" | jq -e '.username == "dev@gondolier.local" and .admin == false' >/dev/null

APPS_DEV_CODE="$(curl -s -o /dev/null -w '%{http_code}' -b "$DEV_COOKIES" "$DOGANA_URL/applications")"
echo "  GET /applications (developer) -> HTTP $APPS_DEV_CODE"
[[ "$APPS_DEV_CODE" == "200" ]] || { echo "FAIL: expected 200 for developer /applications, got $APPS_DEV_CODE" >&2; exit 1; }

AUDIT_DEV_CODE="$(curl -s -o /dev/null -w '%{http_code}' -b "$DEV_COOKIES" "$DOGANA_URL/audit")"
echo "  GET /audit (developer, admin-only route) -> HTTP $AUDIT_DEV_CODE"
[[ "$AUDIT_DEV_CODE" == "403" ]] || { echo "FAIL: expected 403 for developer /audit, got $AUDIT_DEV_CODE" >&2; exit 1; }

echo ""
echo "PASS: Live Dex OIDC PKCE + Consiglio RBAC + Logout Revocation E2E succeeded!"
