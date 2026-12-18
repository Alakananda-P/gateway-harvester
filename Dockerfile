# Build the harvester binary, then ship it with only the provider configs.
FROM golang:1.26-alpine AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -o /out/harvester ./cmd/harvester

FROM alpine:3.20

RUN apk add --no-cache ca-certificates tzdata

# projectDir() derives the module root from the executable path, so the binary
# has to sit at <module>/bin/harvester for providers/ to resolve next to it.
WORKDIR /app/harvester
COPY --from=build /out/harvester /app/harvester/bin/harvester
COPY providers /app/harvester/providers

# Vault files resolve against HARVESTER_ROOT. Render's filesystem is
# ephemeral, so these are lost on redeploy - live keys are pushed to Telegram
# before that matters.
ENV HARVESTER_ROOT=/data
RUN mkdir -p /data/binbox/loot /data/git_core

CMD ["/app/harvester/bin/harvester", "run-all", "--interval", "5m", "--quiet"]
