FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -o /nimbuskv ./cmd/nimbuskv

FROM alpine:3.21
RUN apk add --no-cache ca-certificates
COPY --from=build /nimbuskv /nimbuskv
EXPOSE 8000
ENTRYPOINT ["/nimbuskv"]
CMD ["-host", "0.0.0.0", "-port", "8000"]
