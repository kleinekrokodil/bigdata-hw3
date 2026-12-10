#!/usr/bin/env bash
# Запуск MapReduce-задачи в двух режимах:
#   02-run-mr.sh combiner    — с combiner;
#   02-run-mr.sh nocombiner  — без combiner.
#
# Счётчики задания печатаются в stdout и дублируются в results/part1,
# чтобы их можно было приложить к README без ручного копирования.
set -euo pipefail
set -o pipefail

MODE="${1:-combiner}"
case "${MODE}" in
  combiner)
    # ВАЖНО: combiner — отдельный режим, который печатает "тип<TAB>количество,сумма",
    # то есть ровно в формате mapper-а. Если отдать сюда reducer, он напечатает
    # три колонки, и reducer следующей стадии не сможет их разобрать.
    COMBINER_ARGS=(-combiner "./eventsjob combiner")
    ;;
  nocombiner)
    COMBINER_ARGS=()
    ;;
  *)
    echo "usage: $0 <combiner|nocombiner>" >&2
    exit 2
    ;;
esac

HADOOP_HOME="${HADOOP_HOME:-/opt/hadoop}"
STREAMING_JAR="$(ls "${HADOOP_HOME}"/share/hadoop/tools/lib/hadoop-streaming-*.jar | head -n 1)"

INPUT="${MR_INPUT:-/data/events/events.csv}"
OUTPUT="${MR_OUTPUT:-/data/mr/out-${MODE}}"
RESULT_DIR="/results/part1"

mkdir -p "${RESULT_DIR}"

echo "[hw] удаляю старый результат ${OUTPUT}"
hdfs dfs -rm -r -f "${OUTPUT}" >/dev/null 2>&1 || true

echo "[hw] MapReduce: mode=${MODE}, input=${INPUT}, output=${OUTPUT}"
started=$(date +%s)

hadoop jar "${STREAMING_JAR}" \
  -D mapreduce.job.name="events-by-type-${MODE}" \
  -D mapreduce.job.reduces=1 \
  -files /opt/hw/bin/eventsjob \
  -input "${INPUT}" \
  -output "${OUTPUT}" \
  -mapper "./eventsjob mapper" \
  -reducer "./eventsjob reducer" \
  "${COMBINER_ARGS[@]}" \
  2>&1 | tee "${RESULT_DIR}/mr-${MODE}-counters.txt"

finished=$(date +%s)
echo "[hw] заняло $((finished - started)) c; счётчики сохранены в ${RESULT_DIR}/mr-${MODE}-counters.txt"

echo "[hw] результат задачи:"
hdfs dfs -cat "${OUTPUT}/part-*" | tee "${RESULT_DIR}/mr-${MODE}-result.tsv"

echo "[hw] ключевые счётчики:"
grep -E "Map output records|Combine input records|Combine output records|Reduce input records|Malformed" \
  "${RESULT_DIR}/mr-${MODE}-counters.txt" || true
