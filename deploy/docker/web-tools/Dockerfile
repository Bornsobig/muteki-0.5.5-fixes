FROM ghcr.io/fishcodetech/muteki-web:v0.5.5

USER root

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        file \
        binutils \
        xxd \
        libimage-exiftool-perl \
        ffmpeg \
        binwalk \
        ruby \
    && rm -rf /var/lib/apt/lists/* \
    && gem install zsteg \
        --clear-sources \
        --source https://mirrors.tuna.tsinghua.edu.cn/rubygems/ \
        --no-document \
    && command -v file strings xxd exiftool ffmpeg ffprobe binwalk zsteg ruby

COPY frontend/WebWorkerOrchestration-Dg90fjwp.js /opt/muteki/frontend/assets/WebWorkerOrchestration-Dg90fjwp.js

COPY pi /usr/local/bin/pi
RUN chmod 0755 /usr/local/bin/pi
