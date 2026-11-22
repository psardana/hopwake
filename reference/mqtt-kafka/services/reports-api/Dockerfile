FROM node:24-alpine
WORKDIR /app
# Built from the repository root, to include Hopwake's Node hook.
COPY reference/mqtt-kafka/services/reports-api/server.ts reference/mqtt-kafka/services/reports-api/reports.ts ./
COPY pkg/hook/node/hopwake-hook.ts ./
ENV NODE_ENV=production
USER node
EXPOSE 8083
CMD ["node", "--experimental-strip-types", "server.ts"]
