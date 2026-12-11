# Build the bgutil PO-token provider once, in a throwaway stage, so the runtime
# image does not need compilers or dev dependencies.
FROM node:22-bookworm-slim AS potbuild

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates \
      git \
      python3 \
      make \
      g++ \
 && rm -rf /var/lib/apt/lists/*

RUN git clone --depth 1 --branch 2.0.2 \
      https://github.com/Brainicism/bgutil-ytdlp-pot-provider.git /opt/bgutil \
 && cd /opt/bgutil/server \
 && npm ci --no-audit --no-fund \
 && npx tsc \
 && npm prune --omit=dev \
 && rm -rf /opt/bgutil/.git

FROM node:22-bookworm-slim

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ffmpeg \
      python3 \
      python3-pip \
      ca-certificates \
      curl \
      libcairo2 \
      libpango-1.0-0 \
      libpangocairo-1.0-0 \
      libjpeg62-turbo \
      libgif7 \
      librsvg2-2 \
 && rm -rf /var/lib/apt/lists/* \
 && pip3 install --break-system-packages -U --pre "yt-dlp[default]" bgutil-ytdlp-pot-provider==2.0.2 protobug==1.0.0 \
 && curl -fsSL -o /tmp/yt-dlp-sabr.tar.gz https://github.com/bashonly/yt-dlp/releases/download/sabr/yt-dlp.tar.gz \
 && tar -xzf /tmp/yt-dlp-sabr.tar.gz -C /tmp \
 && YT_SITE="$(python3 -c 'import yt_dlp, os; print(os.path.dirname(yt_dlp.__file__))')" \
 && rm -rf "$YT_SITE" \
 && cp -a /tmp/yt-dlp/yt_dlp "$YT_SITE" \
 && python3 -m compileall -q -f "$YT_SITE" \
 && python3 -m compileall -q -f /usr/local/lib/python3.11/dist-packages/protobug \
 && rm -rf /tmp/yt-dlp /tmp/yt-dlp-sabr.tar.gz \
 && yt-dlp --version

# PO-token provider (BotGuard). yt-dlp's plugin finds it on 127.0.0.1:4416.
COPY --from=potbuild /opt/bgutil /opt/bgutil

WORKDIR /app

COPY package.json server.js bridge.py ./

ENV PORT=8080
ENV POT_URL=http://127.0.0.1:4416
ENV PYTHONUNBUFFERED=1
ENV BRIDGE_SCRIPT=/app/bridge.py
EXPOSE 8080

# Run the provider in the background, then the converter in the foreground.
# The provider's stderr is kept so /health can show why it failed to start.
CMD ["sh", "-c", "node /opt/bgutil/server/build/main.js --host 127.0.0.1 --port 4416 > /tmp/pot.log 2>&1 & exec node server.js"]
