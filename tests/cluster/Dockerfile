# A one-node Slurm cluster with accounting, built from the source in the `slurm` build context.
FROM ubuntu:24.04

ENV DEBIAN_FRONTEND=noninteractive

# hadolint ignore=DL3008
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential \
        libjson-c-dev \
        libjwt-dev \
        libmariadb-dev \
        libmunge-dev \
        mariadb-server \
        munge \
        pkg-config \
        python3 \
    && rm -rf /var/lib/apt/lists/*

# hadolint ignore=DL3022
COPY --from=slurm . /usr/src/slurm
WORKDIR /usr/src/slurm
RUN ./configure --prefix=/usr --sysconfdir=/etc/slurm --disable-debug \
    && make -j "$(nproc)" -C src \
    && make -C src install \
    && rm -rf /usr/src/slurm

RUN useradd --system --no-create-home slurm \
    && useradd --create-home alice \
    && useradd --create-home bob \
    && mkdir -p /etc/slurm /var/spool/slurmctld /var/spool/slurmd /var/log/slurm /run/munge \
    && chown slurm /var/spool/slurmctld /var/log/slurm \
    && chown munge /run/munge \
    && dd if=/dev/urandom of=/etc/munge/munge.key bs=1024 count=1 status=none \
    && chown munge /etc/munge/munge.key \
    && chmod 400 /etc/munge/munge.key

COPY slurm.conf slurmdbd.conf cgroup.conf /etc/slurm/
COPY entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chown slurm /etc/slurm/slurmdbd.conf && chmod 600 /etc/slurm/slurmdbd.conf

WORKDIR /
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
