FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /payonce ./cmd/payonce

FROM alpine:3.22
RUN adduser -D payonce
USER payonce
COPY --from=build /payonce /usr/local/bin/payonce
EXPOSE 8090
ENTRYPOINT ["payonce"]
CMD ["serve", "-addr", "0.0.0.0:8090"]
