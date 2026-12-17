# ---------- Stage 1: build ----------
FROM golang:1.27 AS builder

# copy the whole project into /app
WORKDIR /app
COPY . /app

# compile the application -> /app/ordersystem (static binary, CGO disabled)
RUN chmod +x /app/scripts/build-application.sh && /app/scripts/build-application.sh

# ---------- Stage 2: run ----------
FROM alpine AS run

WORKDIR /app
# only the compiled binary is taken over from the builder stage
COPY --from=builder /app/ordersystem /app/ordersystem

EXPOSE 3000
ENTRYPOINT ["/app/ordersystem"]
