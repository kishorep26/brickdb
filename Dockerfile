# syntax=docker/dockerfile:1
FROM golang:1.27.4-alpine3.24 AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/brickdb ./cmd/brickdb

FROM alpine:3.24.4
RUN adduser -D -u 10001 brick && mkdir /data && chown brick /data
COPY --from=build /out/brickdb /usr/local/bin/brickdb
USER brick
VOLUME /data
EXPOSE 5433
ENTRYPOINT ["brickdb"]
CMD ["serve", "-addr", "0.0.0.0:5433", "/data/brickdb.db"]
