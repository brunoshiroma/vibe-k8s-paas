FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . ./
RUN go build -o /api ./cmd/api && go build -o /worker ./cmd/worker
FROM alpine:3.20 AS runtime
RUN addgroup -S app && adduser -S app -G app
COPY --from=build /api /worker /
USER app
CMD ["/api"]
