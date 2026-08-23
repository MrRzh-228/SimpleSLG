#!/bin/sh
set -eu

: "${SLG_MYSQL_DATABASE:?SLG_MYSQL_DATABASE is required}"
: "${MYSQL_ROOT_PASSWORD_FILE:?MYSQL_ROOT_PASSWORD_FILE is required}"
: "${SLG_APP_PASSWORD_FILE:?SLG_APP_PASSWORD_FILE is required}"

case "$SLG_MYSQL_DATABASE" in *[!A-Za-z0-9_]*) exit 64 ;; esac
root_password=$(cat "$MYSQL_ROOT_PASSWORD_FILE")
app_password=$(cat "$SLG_APP_PASSWORD_FILE")
case "$app_password" in *[!A-Za-z0-9_.-]*) exit 64 ;; esac
[ "$(printf %s "$app_password" | wc -c | tr -d ' ')" -ge 32 ] || exit 64

export MYSQL_PWD=$root_password
mysql --protocol=tcp -h mysql -uroot --database="$SLG_MYSQL_DATABASE" <<SQL
CREATE USER IF NOT EXISTS 'slg_app'@'%' IDENTIFIED BY '${app_password}';
ALTER USER 'slg_app'@'%' IDENTIFIED BY '${app_password}';
REVOKE ALL PRIVILEGES, GRANT OPTION FROM 'slg_app'@'%';
GRANT SELECT ON \`${SLG_MYSQL_DATABASE}\`.\`schema_migrations\` TO 'slg_app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`${SLG_MYSQL_DATABASE}\`.\`outbox_events\` TO 'slg_app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`${SLG_MYSQL_DATABASE}\`.\`processed_commands\` TO 'slg_app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`${SLG_MYSQL_DATABASE}\`.\`accounts\` TO 'slg_app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`${SLG_MYSQL_DATABASE}\`.\`refresh_tokens\` TO 'slg_app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`${SLG_MYSQL_DATABASE}\`.\`worlds\` TO 'slg_app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`${SLG_MYSQL_DATABASE}\`.\`registration_sagas\` TO 'slg_app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`${SLG_MYSQL_DATABASE}\`.\`players\` TO 'slg_app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`${SLG_MYSQL_DATABASE}\`.\`cities\` TO 'slg_app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`${SLG_MYSQL_DATABASE}\`.\`player_resources\` TO 'slg_app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`${SLG_MYSQL_DATABASE}\`.\`city_buildings\` TO 'slg_app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`${SLG_MYSQL_DATABASE}\`.\`troops\` TO 'slg_app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`${SLG_MYSQL_DATABASE}\`.\`player_leases\` TO 'slg_app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`${SLG_MYSQL_DATABASE}\`.\`tasks\` TO 'slg_app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`${SLG_MYSQL_DATABASE}\`.\`tiles\` TO 'slg_app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`${SLG_MYSQL_DATABASE}\`.\`partition_leases\` TO 'slg_app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`${SLG_MYSQL_DATABASE}\`.\`world_buildings\` TO 'slg_app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`${SLG_MYSQL_DATABASE}\`.\`marches\` TO 'slg_app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`${SLG_MYSQL_DATABASE}\`.\`websocket_deliveries\` TO 'slg_app'@'%';
FLUSH PRIVILEGES;
SQL
