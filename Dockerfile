FROM node:22-bookworm-slim

# node-datachannel (WebTorrent 3 WebRTC) and utp-native need native builds when
# a prebuilt binary is not available for the platform (e.g. linux/arm64).
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      build-essential \
      python3 \
      cmake \
      curl \
      ca-certificates \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
RUN mkdir -p /cache
ENV NODE_ENV=production \
    PORT=3000 \
    CACHE_ROOT=/cache

COPY package.json package-lock.json ./
RUN npm ci --omit=dev

COPY . .

EXPOSE 3000
CMD ["node", "server.js"]
