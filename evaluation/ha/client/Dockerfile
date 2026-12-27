FROM golang:1.26-alpine AS builder
WORKDIR /src
COPY . .
RUN go mod init client >/dev/null 2>&1 && CGO_ENABLED=0 go build -o /client .

FROM scratch
COPY --from=builder /client /client
ENTRYPOINT ["/client"]
CMD ["idle"]
