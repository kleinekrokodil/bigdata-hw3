# syntax=docker/dockerfile:1

# Сборка Go-бинарников: они нужны в двух образах — в hadoop (генератор данных
# и MapReduce-задача) и в tools (нагрузочный сценарий Redis).
FROM golang:1.24-alpine AS build
WORKDIR /src

ENV CGO_ENABLED=0 GOOS=linux

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

RUN go build -trimpath -ldflags="-s -w" -o /out/genfile ./cmd/genfile \
 && go build -trimpath -ldflags="-s -w" -o /out/eventsjob ./cmd/eventsjob \
 && go build -trimpath -ldflags="-s -w" -o /out/leaderboard ./cmd/leaderboard

# Образ для NameNode/DataNode/init-скриптов: официальный hadoop плюс наши бинарники.
FROM apache/hadoop:3.4.3 AS hadoop

# В образе apache/hadoop по умолчанию не root, а для chmod и для записи
# в /hadoop/dfs/* (named volume) нужны права root. Compose дополнительно
# задаёт user: "0:0" для всех hadoop-сервисов.
USER root

COPY --from=build /out/ /opt/hw/bin/
COPY part1-hadoop/scripts/ /opt/hw/scripts/

RUN chmod 0755 /opt/hw/bin/* /opt/hw/scripts/*.sh \
 && ln -sf /opt/hw/bin/genfile /usr/local/bin/genfile \
 && ln -sf /opt/hw/bin/eventsjob /usr/local/bin/eventsjob

ENV PATH=/opt/hadoop/bin:/opt/hadoop/sbin:/opt/hw/bin:${PATH}

# Маленький образ для нагрузочного сценария Redis (docker compose run --rm loadgen).
FROM alpine:3.20 AS tools

COPY --from=build /out/ /usr/local/bin/

ENTRYPOINT ["/usr/local/bin/leaderboard"]
