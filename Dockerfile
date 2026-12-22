FROM docker.io/library/rust:1-alpine AS build
RUN apk add --no-cache build-base && mkdir /empty
WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs ./
COPY proto proto
COPY src src
COPY web web
RUN cargo build --release --locked --bin grauri

FROM scratch
COPY --from=build /src/target/release/grauri /grauri
COPY LICENSE NOTICE /
# A new volume takes over this owner.
COPY --from=build --chown=1000:1000 /empty /data
ENV GRAURI_DATA=/data
USER 1000:1000
EXPOSE 6333 6334
ENTRYPOINT ["/grauri"]
