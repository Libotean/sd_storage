#!/usr/bin/env bash
# RNF-01: incarca 20 de fisiere aleatoare, le descarca si compara sumele SHA-256.
# Nodurile trebuie sa fie pornite. Codul de iesire este 1 daca un fisier lipseste sau difera.
cd "$(dirname "$0")/.." || exit 1
count=20
dir="out/integritate-$$" # $$ este PID-ul scriptului, deci numele nu se repeta intre rulari
mkdir -p "$dir/primite" || exit 1

client() { java -cp target/classes ro.ubm.sd.client.Client; }
sum() { # macOS are shasum in loc de sha256sum
    if command -v sha256sum >/dev/null; then sha256sum < "$1"; else shasum -a 256 < "$1"; fi
}

names=()
for ((i = 1; i <= count; i++)); do
    name="test-$$-$i.bin"
    head -c $((RANDOM * 40 + 1)) /dev/urandom > "$dir/$name" # cel mult 1,3 MB
    names+=("$name")
done

# toate comenzile sunt date unui singur client, ca si cum ar fi scrise de la tastatura
{
    for name in "${names[@]}"; do echo "put $dir/$name"; done
    for name in "${names[@]}"; do echo "get $name $dir/primite"; done
    for name in "${names[@]}"; do echo "rm $name"; done
} | client > "$dir/client.txt" 2>&1

ok=0
for name in "${names[@]}"; do
    if [ -f "$dir/primite/$name" ] && [ "$(sum "$dir/$name")" = "$(sum "$dir/primite/$name")" ]; then
        ok=$((ok + 1))
    else
        echo "DIFERIT SAU LIPSA: $name"
    fi
done
echo "$ok din $count fisiere identice"
if [ "$ok" -ne "$count" ]; then
    echo "Mesajele clientului sunt in $dir/client.txt"
    exit 1
fi
rm -r "$dir"
