#!/usr/bin/env bash
# Porneste nodurile n1, n2 si n3 pe acest calculator. Ctrl+C le opreste pe toate.
cd "$(dirname "$0")/.." || exit 1
if [ ! -d target/classes ]; then
    echo "Lipseste target/classes. Ruleaza intai: mvn -q package" >&2
    exit 1
fi
trap 'kill $(jobs -p) 2>/dev/null' EXIT
trap 'exit 0' INT TERM
for i in 1 2 3; do
    java -cp target/classes ro.ubm.sd.node.StorageNode --id "n$i" --port "700$i" --dir "data/n$i" &
done
wait
