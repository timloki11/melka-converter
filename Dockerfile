FROM node:20-bookworm-slim

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ffmpeg \
      python3 \
      python3-pip \
      ca-certificates \
      curl \
 && rm -rf /var/lib/apt/lists/* \
 && pip3 install --break-system-packages -U yt-dlp

WORKDIR /app

COPY package.json server.js ./

ENV PORT=8080
EXPOSE 8080

CMD ["node", "server.js"]
