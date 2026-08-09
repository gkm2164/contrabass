FROM golang:1.22-alpine AS builder
WORKDIR /app
COPY go.mod ./
RUN go mod download
COPY . .
RUN go build -o /contrabass ./cmd/contrabass/

FROM alpine:3.19
COPY --from=builder /contrabass /usr/local/bin/contrabass
EXPOSE 8080
ENTRYPOINT ["contrabass"]
