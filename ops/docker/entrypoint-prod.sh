#!/bin/sh
set -eu

fail() {
    printf '%s\n' "production entrypoint error: $1" >&2
    exit 64
}

is_allowed_secret() {
    case "$1" in
        SLG_COOKIE|SLG_MYSQL_PASSWORD|SLG_REDIS_PASSWORD|SLG_JWT_SECRET) return 0 ;;
        *) return 1 ;;
    esac
}

validate_secret() {
    secret_name=$1
    secret_value=$2
    secret_length=$(printf %s "$secret_value" | wc -c | tr -d ' ')
    [ "$secret_length" -ge 32 ] && [ "$secret_length" -le 128 ] \
        || fail "$secret_name must contain 32-128 characters"
    case "$secret_value" in
        *[!A-Za-z0-9_.-]*) fail "$secret_name contains unsupported characters" ;;
    esac
    lower_value=$(printf %s "$secret_value" | tr '[:upper:]' '[:lower:]')
    case "$lower_value" in
        *replace-*|*development*|*changeme*|*password*) \
            fail "$secret_name contains a forbidden placeholder" ;;
    esac
}

loaded='|'
load_secret() {
    secret_name=$1
    secret_value=$2
    is_allowed_secret "$secret_name" || fail "unknown secret key: $secret_name"
    case "$loaded" in *"|$secret_name|"*) fail "duplicate secret key: $secret_name" ;; esac
    validate_secret "$secret_name" "$secret_value"
    export "$secret_name=$secret_value"
    loaded="${loaded}${secret_name}|"
}

for secret_name in SLG_COOKIE SLG_MYSQL_PASSWORD SLG_REDIS_PASSWORD SLG_JWT_SECRET; do
    eval "secret_present=\${$secret_name+x}"
    [ "${secret_present:-}" != x ] || fail "$secret_name must be supplied through a secret file"
done

[ "${SLG_RUNTIME_MODE:-}" = production ] || fail "SLG_RUNTIME_MODE must be production"
: "${SLG_ROLE:?SLG_ROLE is required}"
: "${SLG_NODE_BASENAME:?SLG_NODE_BASENAME is required}"

if [ -n "${SLG_SECRET_DIR:-}" ] && [ -n "${SLG_SECRET_FILE:-}" ]; then
    fail "set exactly one of SLG_SECRET_DIR or SLG_SECRET_FILE"
elif [ -n "${SLG_SECRET_DIR:-}" ]; then
    [ -d "$SLG_SECRET_DIR" ] || fail "SLG_SECRET_DIR is not a directory"
    for secret_path in "$SLG_SECRET_DIR"/*; do
        [ -e "$secret_path" ] || continue
        [ -f "$secret_path" ] || fail "secret directory contains a non-file entry"
        secret_name=${secret_path##*/}
        is_allowed_secret "$secret_name" || fail "unknown secret file: $secret_name"
        secret_value=$(cat "$secret_path")
        load_secret "$secret_name" "$secret_value"
    done
elif [ -n "${SLG_SECRET_FILE:-}" ]; then
    [ -f "$SLG_SECRET_FILE" ] || fail "SLG_SECRET_FILE is not a file"
    while IFS= read -r secret_line || [ -n "$secret_line" ]; do
        case "$secret_line" in ''|'#'*) continue ;; esac
        case "$secret_line" in *=*) ;; *) fail "invalid secret file record" ;; esac
        secret_name=${secret_line%%=*}
        secret_value=${secret_line#*=}
        load_secret "$secret_name" "$secret_value"
    done < "$SLG_SECRET_FILE"
else
    fail "a secret source is required"
fi

require_loaded() {
    case "$loaded" in *"|$1|"*) ;; *) fail "missing required secret: $1" ;; esac
}

require_loaded SLG_COOKIE
case "$SLG_ROLE" in
    gateway) release=slg_gateway_release ;;
    logic) release=slg_logic_release; require_loaded SLG_MYSQL_PASSWORD;
        require_loaded SLG_REDIS_PASSWORD; require_loaded SLG_JWT_SECRET ;;
    world) release=slg_world_release; require_loaded SLG_MYSQL_PASSWORD;
        require_loaded SLG_REDIS_PASSWORD ;;
    scheduler) release=slg_scheduler_release; require_loaded SLG_MYSQL_PASSWORD;
        require_loaded SLG_REDIS_PASSWORD ;;
    migrate) release=slg_migrate_release; require_loaded SLG_MYSQL_PASSWORD ;;
    *) fail "unsupported SLG_ROLE" ;;
esac

umask 077
printf %s "$SLG_COOKIE" > /home/slg/.erlang.cookie
chmod 0400 /home/slg/.erlang.cookie
unset SLG_COOKIE secret_value secret_line lower_value

release_bin="/opt/slg/releases/$release/bin/$release"
[ -x "$release_bin" ] || fail "release executable is missing"

if [ "${1:-}" = health ]; then
    exec "$release_bin" ping
elif [ "$SLG_ROLE" = migrate ]; then
    exec "$release_bin" eval 'slg_store_migration:run().'
else
    exec "$release_bin" foreground
fi
