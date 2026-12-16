FROM golang:1.27.4-bookworm AS deps
ARG GOPROXY
ENV CGO_ENABLED=0
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
FROM deps AS build
COPY . .
RUN --mount=type=cache,target=/root/.cache/go-build go build -trimpath -o /demo ./auth/examples/casdoor/cmd

FROM scratch
COPY --from=build /demo /demo
ENTRYPOINT ["/demo"]
