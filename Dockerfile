# Built from the binaries of scripts/build-release.sh, for any of the three architectures:
#   docker build -t zlyva .                    with ffmpeg, so browsers also get AC-3 and DTS sound
#   docker build -t zlyva --target slim .      the binary alone, a few megabytes
FROM alpine:3.22 AS binary
ARG TARGETARCH
COPY dist/ /dist/
RUN case "$TARGETARCH" in amd64) a=x86_64 ;; arm64) a=aarch64 ;; arm) a=armv7 ;; *) exit 1 ;; esac \
 && install -m 755 "/dist/zlyva-linux-$a" /zlyva && mkdir /data

FROM scratch AS slim
COPY --from=binary /zlyva /usr/local/bin/zlyva
COPY --from=binary --chown=65532:65532 /data /data
USER 65532:65532
ENV ZLYVA_DATA=/data
EXPOSE 8090
HEALTHCHECK --interval=30s --timeout=5s CMD ["/usr/local/bin/zlyva", "--check"]
ENTRYPOINT ["/usr/local/bin/zlyva"]

FROM alpine:3.22
RUN apk add --no-cache ffmpeg
COPY --from=binary /zlyva /usr/local/bin/zlyva
COPY --from=binary --chown=65532:65532 /data /data
USER 65532:65532
ENV ZLYVA_DATA=/data
EXPOSE 8090
HEALTHCHECK --interval=30s --timeout=5s CMD ["/usr/local/bin/zlyva", "--check"]
ENTRYPOINT ["/usr/local/bin/zlyva"]
