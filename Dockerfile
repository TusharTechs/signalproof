FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/signalproof .

FROM alpine:3.22
RUN apk add --no-cache ca-certificates tzdata && adduser -D -u 10001 app && mkdir /data && chown app /data
USER app
COPY --from=build /out/signalproof /usr/local/bin/signalproof
ENV PORT=8080 DB_PATH=/data/signalproof.db
VOLUME /data
EXPOSE 8080
ENTRYPOINT ["signalproof"]
CMD ["serve"]
