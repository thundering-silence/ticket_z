# STAGE 1: Builder
FROM rust:1-slim-bullseye AS builder

WORKDIR /app

# Install build dependencies (OpenSSL is needed for Postgres/Reqwest)
RUN apt-get update && apt-get install -y pkg-config libssl-dev

# Copy only dependency files first to cache dependencies
COPY Cargo.toml Cargo.lock ./

# Create a dummy main.rs to compile dependencies only
# This saves massive time on re-builds
RUN mkdir src 
RUN echo "fn main() {}" > src/main.rs
RUN cargo build --release

# Now copy the real source code
COPY . .

# Force SQLx to use the offline cached data
ENV SQLX_OFFLINE=true

# Touch main.rs to force a rebuild of your app code (not deps)
RUN touch src/main.rs
RUN cargo build --release

# STAGE 2: Runtime (Tiny Image)
FROM debian:bullseye-slim

WORKDIR /app

# Install runtime dependencies
RUN apt-get update && apt-get install -y libssl-dev ca-certificates && rm -rf /var/lib/apt/lists/*

# Copy the binary from the builder stage
COPY --from=builder /app/target/release/ticket_z /app/ticket_z

# Create a non-root user for security
RUN useradd -ms /bin/bash appuser
USER appuser

# Expose the port
EXPOSE 3000

# Run it
CMD ["./ticket_z"]