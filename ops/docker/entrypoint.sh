#!/bin/sh
set -eu

: "${SLG_NODE_BASENAME:?SLG_NODE_BASENAME is required}"
: "${SLG_COOKIE:?SLG_COOKIE is required}"
: "${SLG_APPS:?SLG_APPS is required}"

# SLG_APPS 由受信任的 Compose/release 配置提供；长期进程由对应 OTP supervision tree 管理。
if [ "${SLG_MIGRATE_ONLY:-false}" = "true" ]; then
    exec erl \
        -noshell \
        -sname "${SLG_NODE_BASENAME}" \
        -setcookie "${SLG_COOKIE}" \
        -pa /opt/slg/_build/default/lib/*/ebin \
        -s slg_store_migration run
fi

exec erl \
    -noshell \
    -sname "${SLG_NODE_BASENAME}" \
    -setcookie "${SLG_COOKIE}" \
    -kernel inet_dist_listen_min 9100 inet_dist_listen_max 9100 \
    -pa /opt/slg/_build/default/lib/*/ebin \
    -s slg_core_boot start
