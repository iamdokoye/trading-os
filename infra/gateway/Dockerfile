FROM node:22-slim AS builder

WORKDIR /app/packages

RUN apt-get update && apt-get install -y --no-install-recommends python3 make g++ \
    && rm -rf /var/lib/apt/lists/*

# Risk engine is a local file: dependency of the gateway; build it first so dist/ exists.
COPY packages/risk/package.json packages/risk/package-lock.json* packages/risk/tsconfig.json ./risk/
RUN cd risk && npm install --no-audit --no-fund
COPY packages/risk/src ./risk/src
RUN cd risk && npm run build

WORKDIR /app/packages/gateway
COPY packages/gateway/package.json packages/gateway/package-lock.json ./
RUN npm ci

COPY packages/gateway/tsconfig.json ./
COPY packages/gateway/src ./src

RUN npm run typecheck

FROM node:22-slim

WORKDIR /app/packages/gateway
ENV NODE_ENV=production

COPY --from=builder /app/packages/risk /app/packages/risk
COPY --from=builder /app/packages/gateway /app/packages/gateway
# Predictive Shield champion model is read at ../shield/models/champion.json
COPY packages/shield/models /app/packages/shield/models
COPY packages/shield/models /app/packages/shield/models-seed
COPY infra/schema.sql /app/infra/schema.sql

# Same UID as infra/recorder/Dockerfile: both images share the shieldmodels volume.
RUN useradd --uid 10001 --create-home gateway && chown -R gateway /app
USER gateway

CMD ["npm", "run", "bot:tg"]
