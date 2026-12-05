FROM alpine:3.22 AS build
RUN apk add --no-cache go g++ libtorrent-rasterbar-dev boost-dev
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
ENV CGO_ENABLED=1 GOFLAGS=-buildvcs=false
RUN go build -trimpath -ldflags="-s -w" -o /out/dlserve ./cmd/dlserve

FROM alpine:3.22
RUN apk add --no-cache libtorrent-rasterbar ca-certificates curl
COPY --from=build /out/dlserve /usr/local/bin/dlserve
EXPOSE 3100
ENV PORT=3100 CACHE_ROOT=/cache
CMD ["/usr/local/bin/dlserve"]
