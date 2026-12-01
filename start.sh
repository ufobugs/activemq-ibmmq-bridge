#!/bin/sh
set -eu

# Set this to the JDK installation directory when needed.
# export JAVA_HOME="/opt/jdk-21"

if [ "$#" -gt 1 ]; then
    printf '%s\n' 'Usage: sh start.sh [bridge.properties]' >&2
    exit 2
fi

app_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
config=${1:-"$app_dir/bridge.properties"}
java=java
if [ -n "${JAVA_HOME:-}" ]; then
    java="$JAVA_HOME/bin/java"
fi

exec "$java" -jar "$app_dir/target/mq-bridge.jar" "$config"
