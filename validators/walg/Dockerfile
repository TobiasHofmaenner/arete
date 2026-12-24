# arete-validator-walg
#
# Bundles wal-g (Postgres flavor) for the validation Jobs the arete operator
# starts. The version is pinned per arete release and cannot be overridden by
# users. wal-g reads repositories written by older versions, so a new binary in
# this image is also an early test that existing repositories stay readable.
#
# Runtime contract: the arete controller starts this image as a Job with
# `command: ["wal-g", ...]` and credentials and configuration as environment
# variables (AWS_*, WALG_S3_PREFIX, optional WALG_LIBSODIUM_KEY for encrypted
# repositories).

# wal-g release inside the plugin image below, without the leading "v". The
# build fails if the binary reports another version, so the label cannot lie.
ARG WALG_VERSION=3.0.8

# The exact wal-g binary that cnpg-plugin-wal-g ships, not the tarball of the
# wal-g GitHub release: both report the same version, but they are built with
# different Go and libsodium versions, and the plugin's binary is the one that
# writes the repositories arete validates. The version therefore follows the
# plugin's releases and not the newest wal-g release.
FROM ghcr.io/wal-g/cnpg-plugin-wal-g:0.3.2@sha256:b87278448fa2b3599605c97282eed4bc807e140055503f603cf8188cbfb05898 AS walg-source

# Same base as the plugin's own image, so the binary runs where its producer
# tests it. The validation scripts also need the shell and the GNU tools in it.
FROM ubuntu:24.04@sha256:541f4bc68ba6724c7bbf055e3f8e9fd1be134f690a5521a22e7904249ed82f09
ARG WALG_VERSION
# wal-g is linked statically except for glibc, so it needs no library packages.
#
# wal-g calls user.Lookup() at startup and crashes if the running UID has no
# /etc/passwd entry. arete runs validator pods with runAsUser=65532, so create
# a matching account (same name, group and ID as the distroless nonroot user).
#
# The upgrade brings in security fixes that are newer than the pinned base.
RUN export DEBIAN_FRONTEND=noninteractive && \
    apt-get update && \
    apt-get upgrade -y && \
    apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/* && \
    groupadd --gid 65532 nonroot && \
    useradd --uid 65532 --gid 65532 --no-create-home --shell /usr/sbin/nologin nonroot
COPY --from=walg-source /usr/local/bin/wal-g /usr/local/bin/wal-g
USER 65532:65532

# The binary starts as the nonroot user and is the version the label promises.
RUN wal-g --version && wal-g --version | grep -qwF "v${WALG_VERSION}"

# Version metadata, readable with `docker inspect` without running the binary.
LABEL org.opencontainers.image.source="https://github.com/TobiasHofmaenner/arete"
LABEL org.opencontainers.image.title="arete-validator-walg"
LABEL org.opencontainers.image.description="wal-g binary bundled for use by the arete operator's E2-E4 validators"
LABEL org.opencontainers.image.licenses="Apache-2.0"
LABEL net.thfops.arete.walg-version="${WALG_VERSION}"

ENTRYPOINT ["/usr/local/bin/wal-g"]
