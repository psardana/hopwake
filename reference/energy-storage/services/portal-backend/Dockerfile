FROM node:24-alpine
WORKDIR /app
# Built from the repository root, to include Hopwake's Node hook.
COPY reference/energy-storage/services/portal-backend/server.ts reference/energy-storage/services/portal-backend/portal.ts ./
COPY pkg/hook/node/hopwake-hook.ts ./
ENV NODE_ENV=production
USER node
EXPOSE 8083
CMD ["node", "--experimental-strip-types", "server.ts"]
