#!/usr/bin/env bash

set -euo pipefail

pattern="${1:-processed event id=}"

shopt -s nullglob
logs=( logs/worker.*.log )
if [ "${#logs[@]}" -eq 0 ]; then
  logs=( logs/*.log )
fi
shopt -u nullglob

if [ "${#logs[@]}" -eq 0 ]; then
  echo "Nenhum arquivo .log encontrado em logs/."
  exit 0
fi

line_count="$(grep -hF "$pattern" "${logs[@]}" | wc -l | tr -d ' ')"
if [ "$line_count" = "0" ]; then
  echo "Nenhuma linha encontrada com o padrão: '$pattern'"
  exit 0
fi

duplicates="$(
  grep -hF "$pattern" "${logs[@]}" \
    | sed -E 's/.*event id=([0-9]+).*/\1/' \
    | grep -E '^[0-9]+$' \
    | sort -n \
    | uniq -c \
    | awk '$1>1'
)"

if [ -z "$duplicates" ]; then
  echo "Sem duplicados."
  echo "Total de linhas analisadas: $line_count"
  exit 0
fi

echo "Com duplicados."
echo "Total de linhas analisadas: $line_count"
echo "IDs duplicados (contagem id):"
echo "$duplicates"
