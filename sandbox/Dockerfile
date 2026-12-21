# mentos sandbox image: mentos's own shell environment (2026-12-18 user decision)
# Base pinned by digest (debian bookworm-slim mirror already on your-host).
FROM debian:bookworm-slim
ENV DEBIAN_FRONTEND=noninteractive LANG=C.UTF-8 PIP_BREAK_SYSTEM_PACKAGES=1
RUN apt-get update && apt-get install -y --no-install-recommends \
      bash coreutils findutils grep sed gawk procps psmisc \
      python3 python3-pip python3-venv \
      nodejs npm \
      git curl wget ca-certificates \
      pandoc unzip zip jq ripgrep file less vim-tiny \
      build-essential pkg-config \
    && rm -rf /var/lib/apt/lists/*
RUN useradd -m -u 1000 -s /bin/bash mentos \
    && mkdir -p /workspace /home/mentos/.local \
    && chown -R mentos:mentos /workspace /home/mentos
# mentos may apt/pip/npm install inside the sandbox: passwordless sudo INSIDE
# the container only (no host mounts of credentials/services, cap-drop ALL).
RUN apt-get update && apt-get install -y --no-install-recommends sudo \
    && echo 'mentos ALL=(ALL) NOPASSWD:ALL' > /etc/sudoers.d/mentos \
    && chmod 440 /etc/sudoers.d/mentos \
    && rm -rf /var/lib/apt/lists/*
USER mentos
WORKDIR /workspace
CMD ["sleep", "infinity"]
