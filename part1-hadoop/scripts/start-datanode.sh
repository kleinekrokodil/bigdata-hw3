#!/usr/bin/env bash
# Запуск DataNode. DataNode сам переподключается к NameNode,
# поэтому ждать его отдельно не нужно.
set -euo pipefail

echo "[hw] запускаю DataNode $(hostname), каталог данных ${DATANODE_DIR:-/hadoop/dfs/data}"
exec hdfs datanode
