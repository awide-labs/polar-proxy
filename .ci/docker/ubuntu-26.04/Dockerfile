FROM ubuntu:26.04

ARG DOCKERFILE_VERSION

LABEL dockerfile_version="$DOCKERFILE_VERSION"
ENV IMAGE_VERSION="$DOCKERFILE_VERSION"

ARG DEBIAN_FRONTEND=noninteractive

# Install eatmydata first so it can wrap the rest of this RUN.
# docker/utils/apt-mirrors.sh is optional: a fork whose runners are far from
# archive.ubuntu.com ships it to point apt at faster mirrors. Without it,
# apt uses the stock sources. A COPY of a missing file fails the build, so
# docker/ is mounted instead; only docker/, so that a change to the other
# .ci/ scripts keeps this layer cached.
RUN --mount=type=bind,source=docker,target=/mnt/ci-docker \
    if [ -x /mnt/ci-docker/utils/apt-mirrors.sh ]; then /mnt/ci-docker/utils/apt-mirrors.sh; fi \
    && apt-get update -qq \
    && apt-get install -y -qq --no-install-recommends eatmydata \
    && eatmydata apt-get install -y -qq --no-install-recommends \
    build-essential \
    git \
    automake \
    autoconf \
    libtool \
    bison \
    flex \
    patch \
    pkg-config \
    ca-certificates \
    wget \
    curl \
    perl \
    libipc-run-perl \
    locales-all \
    python3 \
    jq \
    libssl-dev \
    uuid-dev \
    libicu-dev \
    libevent-dev \
    libgnutls28-dev \
    libtirpc-dev \
    libzstd-dev \
    valgrind \
    libreadline-dev \
    zlib1g-dev \
    gnupg \
    apt-transport-https \
    ccache \
    python3-pip \
    ruby-dev \
    iproute2 \
    mysql-client \
    lcov \
    libprotobuf-dev \
    && rm -rf /var/lib/apt/lists/* /tmp/* /var/tmp/*

# Pin CMake below 4.0 instead of using Ubuntu 26.04's apt package: CMake 4.0
# hard-removed OLD-behavior support for several ancient policies (CMP0018,
# CMP0022, CMP0042, CMP0045, ...) that the vendored TAP-test C-client trees
# (test/deps/mariadb-connector-c, mysql-connector-c) still set to OLD.
RUN pip install --no-cache-dir --break-system-packages "cmake==3.31.6"

# For future shell calls (none yet)
# SHELL ["/usr/bin/eatmydata", "/bin/sh", "-c"]

# fpm builds the packages, see .ci/package.sh.
RUN gem install --no-document fpm

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

ENTRYPOINT ["/entrypoint.sh"]
