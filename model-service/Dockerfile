# syntax=docker/dockerfile:1
# The model service for StatsWales smart search (see README.md).

# The model files aren't in git, as they're too large. They come from a release of this repo, checked against their
# sha256, so a changed file stops the build. README.md says how to make a new release.
FROM node:24-slim AS model

ADD --checksum=sha256:5ef142067d4b15c8a16cafe418da38b95644aae227b2d870f5d4721c87669f4c \
    https://github.com/Marvell-Consulting/statswales-backend/releases/download/model-e5-large-instruct-trim-int8-v1/e5-large-instruct-trim-int8-v1.tar.gz \
    /tmp/model.tar.gz
RUN mkdir /model && tar -xzf /tmp/model.tar.gz -C /model --strip-components=1 --no-same-owner

# This is the deployable image
FROM node:24-slim AS runner

RUN apt-get update && apt-get upgrade -y && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY package*.json ./

# Install only production dependencies. onnxruntime-node's install script only downloads GPU libraries, which this
# service doesn't use, so skip it. Its package holds the processor library for every platform, so keep only Linux's.
# Then remove npm, which isn't needed at runtime (CMD runs node directly).
RUN npm ci --omit=dev --ignore-scripts --no-audit --no-fund && \
    find node_modules/onnxruntime-node/bin -mindepth 2 -maxdepth 2 -type d ! -name linux -exec rm -rf {} + && \
    npm cache clean --force && rm -rf /root/.npm && \
    rm -rf /usr/local/lib/node_modules/npm /usr/local/bin/npm /usr/local/bin/npx

COPY --from=model /model ./model
COPY src ./src

ENV NODE_ENV=production
ENV MODEL_DIR=/app/model
ENV PORT=8080
EXPOSE 8080

HEALTHCHECK --interval=60s --timeout=3s --start-period=30s --retries=3 \
    CMD ["node", "-e", "fetch('http://127.0.0.1:8080/health').then((r) => process.exit(r.ok ? 0 : 1), () => process.exit(1))"]

# set the user to non-root (node)
USER node

CMD ["node", "src/server.js"]
