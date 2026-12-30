FROM docker.io/library/rust:1-alpine AS build
RUN apk add --no-cache build-base && mkdir /empty
WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs ./
COPY proto proto
COPY src src
COPY web web
# The program names this commit: docker build --build-arg GRAURI_COMMIT=$(git rev-parse HEAD)
ARG GRAURI_COMMIT
# The caches stay between builds and are not part of the image.
RUN --mount=type=cache,target=/src/target --mount=type=cache,target=/usr/local/cargo/registry \
    cargo build --release --locked --bin grauri && cp target/release/grauri /grauri

FROM scratch
COPY --from=build /grauri /grauri
COPY LICENSE NOTICE /
# A new volume takes over this owner.
COPY --from=build --chown=1000:1000 /empty /data
ENV GRAURI_DATA=/data
USER 1000:1000
EXPOSE 6333 6334
ENTRYPOINT ["/grauri"]
