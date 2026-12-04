# syntax=docker/dockerfile:1.7

FROM node:24.13.1 AS build

WORKDIR /app/agent

COPY demo/pi-agent-runtime/runtime/package.json demo/pi-agent-runtime/runtime/package-lock.json ./
RUN npm ci --ignore-scripts

COPY demo/pi-agent-runtime/runtime/tsconfig.json ./
COPY demo/pi-agent-runtime/runtime/src ./src
COPY api/runtime/v1/runtime.proto /app/proto/runtime.proto
RUN npm run build

FROM node:24.13.1

WORKDIR /app/agent

COPY --from=build /app/agent/node_modules ./node_modules
COPY --from=build /app/agent/dist ./dist
COPY --from=build /app/proto /app/proto

ENV HOME=/workspace/.home \
    KRUNTIME_WORKSPACE_ROOT=/workspace \
    PORT=9092

USER 65532
ENTRYPOINT ["node", "dist/src/main.js"]
