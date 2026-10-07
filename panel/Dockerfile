# syntax=docker/dockerfile:1
# indexer-hub panel: API server + web UI + the `hub` CLI.
# Build context = the REPO ROOT:  docker build -f panel/Dockerfile -t indexer-hub-panel .
#
# Runs as root on purpose (docs/PLAN.md): it holds the Docker socket, which is root-equivalent on
# the host anyway, and it must connect to the Caddy admin socket that Caddy creates as root (0755)
# in the shared /run/edge volume. Mount the Docker socket read-write; the panel only ever acts on
# containers of its own compose project.

ARG NODE_IMAGE=node:24-slim
ARG PNPM_VERSION=11.2.2

FROM ${NODE_IMAGE} AS pnpm
ARG PNPM_VERSION
ENV CI=true
RUN npm install -g pnpm@${PNPM_VERSION} && pnpm --version

# ── web UI (panel/web → panel/web/dist) ──
FROM pnpm AS web
WORKDIR /src/panel/web
COPY panel/web/ ./
# a host node_modules / dist that slipped into the context is never reused
RUN rm -rf node_modules dist \
 && if [ -f pnpm-lock.yaml ]; then pnpm install --frozen-lockfile; else pnpm install; fi \
 && pnpm build \
 && test -f dist/index.html

# ── server (panel/src → panel/dist) ──
FROM pnpm AS server
WORKDIR /src/panel
COPY panel/package.json panel/pnpm-lock.yaml ./
RUN pnpm install --frozen-lockfile
COPY panel/tsconfig.json panel/tsconfig.build.json ./
COPY panel/src ./src
RUN pnpm build

# ── production dependencies only ──
FROM pnpm AS deps
WORKDIR /app
COPY panel/package.json panel/pnpm-lock.yaml ./
RUN pnpm install --frozen-lockfile --prod

# ── runtime ──
FROM ${NODE_IMAGE}
ENV NODE_ENV=production \
    HUB_DB_PATH=/data/hub.db \
    HUB_WEB_DIR=/app/web/dist
WORKDIR /app
COPY --from=deps /app/node_modules ./node_modules
COPY panel/package.json ./
COPY --from=server /src/panel/dist ./dist
COPY --from=web /src/panel/web/dist ./web/dist
RUN printf '#!/bin/sh\nexec node --disable-warning=ExperimentalWarning /app/dist/cli.js "$@"\n' > /usr/local/bin/hub \
 && chmod 0755 /usr/local/bin/hub \
 && mkdir -p /data /run/edge
VOLUME /data
EXPOSE 8080 8081
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD ["node", "-e", "fetch('http://127.0.0.1:'+(process.env.HUB_INTERNAL_PORT||8081)+'/internal/health').then(r=>process.exit(r.ok?0:1),()=>process.exit(1))"]
CMD ["node", "--disable-warning=ExperimentalWarning", "dist/server/main.js"]
