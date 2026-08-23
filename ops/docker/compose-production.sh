#!/bin/sh
set -eu

fail() {
    printf '%s\n' "production compose error: $1" >&2
    exit 64
}

[ "$#" -ge 2 ] || fail "usage: compose-production.sh ENV_FILE COMPOSE_ARGS..."
command -v realpath >/dev/null 2>&1 || fail "realpath is required"

env_file=$1
shift
[ -f "$env_file" ] || fail "environment file is not a regular file"

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
repo_root=$(realpath "$script_dir/../..")
web_root=$(realpath "$repo_root/../SLG_WEB")

secret_keys='SLG_COOKIE_FILE SLG_MYSQL_ROOT_PASSWORD_FILE SLG_MYSQL_MIGRATE_PASSWORD_FILE SLG_MYSQL_APP_PASSWORD_FILE SLG_REDIS_PASSWORD_FILE SLG_JWT_SECRET_FILE'
for secret_key in $secret_keys; do
    secret_path=$(awk -v key="$secret_key" '
        index($0, key "=") == 1 {
            count += 1
            value = substr($0, length(key) + 2)
            sub(/\r$/, "", value)
        }
        END {
            if (count != 1) exit 2
            print value
        }
    ' "$env_file") || fail "$secret_key must appear exactly once"
    [ -n "$secret_path" ] || fail "$secret_key must not be empty"
    case "$secret_path" in
        /*|[A-Za-z]:[\\/]*) ;;
        *) fail "$secret_key must use an absolute path" ;;
    esac
    [ -f "$secret_path" ] || fail "$secret_key does not name a regular file"
    resolved_path=$(realpath "$secret_path") || fail "$secret_key cannot be resolved"
    case "$resolved_path" in
        "$repo_root"|"$repo_root"/*|"$web_root"|"$web_root"/*)
            fail "$secret_key must resolve outside both build contexts"
            ;;
    esac
done

if [ "$1" = "--check-only" ]; then
    [ "$#" -eq 1 ] || fail "--check-only accepts no additional arguments"
    exit 0
fi

export SLG_SECRET_PATHS_VALIDATED=1
exec docker compose --env-file "$env_file" -f "$repo_root/docker-compose.production.yml" "$@"
