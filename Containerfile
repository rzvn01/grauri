FROM docker.io/library/rust:1-alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN cargo build --release --locked --bin vecstore

FROM scratch
COPY --from=build /src/target/release/vecstore /vecstore
COPY LICENSE /LICENSE
ENV VECSTORE_DATA=/data
USER 1000:1000
EXPOSE 6333
ENTRYPOINT ["/vecstore"]
