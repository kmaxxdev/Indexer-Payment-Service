# Edge router: Caddy whose whole config (domains, paths, upstreams, token checks, IP allowlists) is
# pushed by the panel through the admin API on a unix socket shared with it (volume edge_admin).
# --resume keeps the last pushed config across restarts. Build context = REPO ROOT.
# Two servers (docs/PLAN.md, "Edge v2"): public :8080 (the Coolify domain; the panel under
# /<HUB_PANEL_MASK>/, every unrouted path answers like an empty proxy) and private :8081 (published on
# HUB_BIND_IP, no panel). /healthz answers on both; on the public one only to loopback (this HEALTHCHECK).
# Until the panel's first push (base.json) the public server answers 503 "no available server".
FROM caddy:2.10-alpine
COPY edge/base.json /etc/caddy/base.json
ARG SOURCE_COMMIT=unknown
LABEL org.opencontainers.image.revision=$SOURCE_COMMIT
EXPOSE 8080 8081
HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
  CMD wget -qO /dev/null http://127.0.0.1:8080/healthz || exit 1
CMD ["caddy", "run", "--resume", "--config", "/etc/caddy/base.json"]
