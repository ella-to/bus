###############################################################################
### build stage 
###############################################################################
FROM golang:1.27-alpine3.23 AS builder

## INSTALL DEPENDENCIES
RUN apk add --update --no-cache curl git make musl-dev gcc bash

WORKDIR /src

COPY . .

## TEST GO UNIT TESTS
RUN go test -race -timeout 120s ./... -v

ARG GIT_COMMIT
ARG VERSION

## BUILD API 
# VERSION is optional: without it, the version in bus.go is used
RUN go build -ldflags="-w -s -X ella.to/bus.GitCommit=${GIT_COMMIT} ${VERSION:+-X ella.to/bus.Version=${VERSION}}" -o ./bin/bus cmd/bus/main.go

###############################################################################
### run stage
###############################################################################
FROM alpine:3.23
COPY --from=builder /src/bin/bus ./bus

EXPOSE 2021
CMD ["./bus", "server"]