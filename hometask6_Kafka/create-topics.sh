#!/bin/sh
set -eu

prefix=${1:-}
case "$prefix" in
    ''|-*|*[!a-zA-Z0-9._-]*)
        echo "Использование: create-topics.sh <префикс>" >&2
        exit 2
        ;;
esac

# При удалении kafka-topics.sh воспринимает имя топика как регулярное выражение.
escaped=$(printf '%s' "$prefix" | sed 's/\./\\./g')
kafka-topics.sh --bootstrap-server "$BS" --delete --if-exists \
    --topic "transfers|${escaped}\.(ledger|balances|duplicates)"

create_topic() {
    kafka-topics.sh --bootstrap-server "$BS" --create --topic "$1" \
        --partitions 6 --replication-factor 3 \
        --config min.insync.replicas=2 --config "$2"
}

create_topic transfers retention.ms=-1
create_topic "$prefix.ledger" retention.ms=-1
create_topic "$prefix.balances" cleanup.policy=compact
create_topic "$prefix.duplicates" retention.ms=-1
