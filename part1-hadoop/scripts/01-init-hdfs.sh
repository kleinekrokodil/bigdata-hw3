#!/usr/bin/env bash
# Одноразовый init-сервис части 1:
#   1) ждёт, пока NameNode выйдет из safe mode и зарегистрируются DataNode;
#   2) генерирует CSV с событиями (по умолчанию ~210 МБ);
#   3) загружает его в HDFS.
#
# Повторный запуск безопасен: если файл уже в HDFS, генерация пропускается.
set -euo pipefail

HDFS_PATH="${EVENTS_HDFS_PATH:-/data/events/events.csv}"
LOCAL_PATH="${EVENTS_LOCAL_PATH:-/tmp/events.csv}"
TARGET_MB="${EVENTS_TARGET_MB:-210}"
BAD_RATE="${EVENTS_BAD_RATE:-0.001}"
SEED="${EVENTS_SEED:-42}"
EXPECTED_DATANODES="${EXPECTED_DATANODES:-3}"

echo "[hw] шаг 1/3: жду выхода NameNode из safe mode"
ready=0
for attempt in $(seq 1 120); do
  if hdfs dfsadmin -safemode get 2>/dev/null | grep -q "Safe mode is OFF"; then
    echo "[hw] NameNode готов (попытка ${attempt})"
    ready=1
    break
  fi
  sleep 3
done
if [ "${ready}" -ne 1 ]; then
  echo "[hw] NameNode не вышел из safe mode за 6 минут" >&2
  hdfs dfsadmin -safemode get >&2 || true
  exit 1
fi

echo "[hw] шаг 2/3: жду регистрации DataNode (нужно ${EXPECTED_DATANODES})"
live=0
for attempt in $(seq 1 60); do
  live="$(hdfs dfsadmin -report -live 2>/dev/null | grep -c "Name: " || true)"
  echo "[hw] живых DataNode: ${live}"
  if [ "${live}" -ge "${EXPECTED_DATANODES}" ]; then
    break
  fi
  sleep 3
done
if [ "${live}" -lt 1 ]; then
  echo "[hw] ни один DataNode не зарегистрировался — загружать файл некуда" >&2
  exit 1
fi

echo "[hw] шаг 3/3: данные в HDFS"
hdfs dfs -mkdir -p "$(dirname "${HDFS_PATH}")"

if hdfs dfs -test -e "${HDFS_PATH}"; then
  echo "[hw] ${HDFS_PATH} уже существует — генерацию и загрузку пропускаю"
else
  echo "[hw] генерирую ${TARGET_MB} МБ событий (битых строк: $(awk "BEGIN{printf \"%.2f%%\", ${BAD_RATE}*100}"))"
  genfile -out "${LOCAL_PATH}" -target-mb "${TARGET_MB}" -bad-rate "${BAD_RATE}" -seed "${SEED}"

  echo "[hw] загружаю в HDFS"
  hdfs dfs -put -f "${LOCAL_PATH}" "${HDFS_PATH}"
  rm -f "${LOCAL_PATH}"
fi

echo "[hw] содержимое HDFS:"
hdfs dfs -ls -h "$(dirname "${HDFS_PATH}")"

echo "[hw] жду, когда репликация догонит dfs.replication=3"
for attempt in $(seq 1 12); do
  # В выводе fsck после двоеточия стоит табуляция, поэтому берём [[:space:]].
  under="$(hdfs fsck "${HDFS_PATH}" -blocks 2>/dev/null \
    | grep -o 'Under-replicated blocks:[[:space:]]*[0-9]*' \
    | grep -o '[0-9]*$' || true)"
  echo "[hw] under-replicated blocks: ${under:-?}"
  if [ "${under}" = "0" ]; then
    break
  fi
  sleep 3
done

echo "[hw] готово"
