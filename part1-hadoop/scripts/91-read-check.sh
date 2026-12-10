#!/usr/bin/env bash
# Проверка, что файл читается из HDFS, когда один DataNode остановлен.
# Полное чтение 210 МБ идёт через оставшиеся две реплики.
set -euo pipefail

HDFS_PATH="${MR_INPUT:-/data/events/events.csv}"
RESULT_DIR="/results/part1"
OUT="${RESULT_DIR}/read-check.txt"

mkdir -p "${RESULT_DIR}"
started=$(date +%s)

{
  echo "[hw] путь: ${HDFS_PATH}"
  echo "[hw] первые строки файла:"
  # -head читает только начало файла: не тянем через сеть все 210 МБ,
  # чтобы показать формат данных.
  hdfs dfs -head "${HDFS_PATH}" | sed -n '1,3p'

  echo
  echo "[hw] полное чтение файла:"
  lines="$(hdfs dfs -cat "${HDFS_PATH}" | wc -l)"
  finished=$(date +%s)
  echo "[hw] строк прочитано: ${lines}"
  echo "[hw] заняло: $((finished - started)) c"
} | tee "${OUT}"
