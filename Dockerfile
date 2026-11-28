# syntax=docker/dockerfile:1
#
# docker build -t brickdb .
# docker run -e BRICKDB_PASSWORD=change-me -p 127.0.0.1:5433:5433 -v brickdb-data:/data brickdb
#
# The server listens on 0.0.0.0 inside the container (required for port
# publishing), so it refuses to start without BRICKDB_PASSWORD. Auth is
# cleartext and there is no TLS: publish the port on 127.0.0.1 (as above) or
# a trusted network only.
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
CMD ["serve", "-addr", "0.0.0.0:5433", "-max-conns", "32", "/data/brickdb.db"]
