#!/usr/bin/env bash
# Снимок fsck: сколько блоков у файла, где лежат реплики, есть ли
# недореплицированные блоки. Вывод дублируется в results/part1 —
# именно эти файлы удобно прикладывать к README и скринкасту.
#
# Использование:
#   docker compose exec namenode bash /opt/hw/scripts/90-fsck.sh healthy
#   docker compose exec namenode bash /opt/hw/scripts/90-fsck.sh datanode3-down
set -euo pipefail

LABEL="${1:-current}"
HDFS_PATH="${2:-${MR_INPUT:-/data/events/events.csv}}"
OUT="/results/part1/fsck-${LABEL}.txt"

mkdir -p "$(dirname "${OUT}")"

echo "[hw] fsck ${HDFS_PATH} -> ${OUT}"
hdfs fsck "${HDFS_PATH}" -files -blocks -locations 2>&1 | tee "${OUT}"

echo
echo "[hw] краткая сводка:"
# Строки сводки fsck начинаются с пробела, поэтому [[:space:]]* обязателен.
grep -E "^[[:space:]]*(Status|Total blocks|Minimally replicated|Under-replicated|Over-replicated|Average block replication|Missing replicas|Number of data-nodes|Number of racks)" \
  "${OUT}" || true

echo
echo "[hw] блоки и их размещение:"
grep -E "len=[0-9]+ Live_repl" "${OUT}" || true
