#!/usr/bin/env bash
# Запуск NameNode: при первом старте форматируем каталог метаданных,
# при последующих — просто поднимаем NameNode на готовых данных.
set -euo pipefail

NAME_DIR="${NAMENODE_DIR:-/hadoop/dfs/name}"

mkdir -p "${NAME_DIR}"

if [ ! -f "${NAME_DIR}/current/VERSION" ]; then
  echo "[hw] каталог ${NAME_DIR} пуст — форматирую NameNode"
  # -nonInteractive обязателен: без него format ждёт подтверждения с клавиатуры.
  hdfs namenode -format -nonInteractive
else
  echo "[hw] найден существующий VERSION в ${NAME_DIR} — форматирование пропущено"
fi

exec hdfs namenode
