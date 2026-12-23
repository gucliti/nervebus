# syntax=docker/dockerfile:1

FROM node:24-alpine AS builder
WORKDIR /src/web

COPY web/package.json web/package-lock.json ./
RUN npm ci

COPY internal/api/testdata/api_contract.json /src/internal/api/testdata/api_contract.json
COPY internal/bus/testdata/envelope_contract.json /src/internal/bus/testdata/envelope_contract.json
COPY web/ ./
RUN npm run build

FROM nginx:alpine AS web
COPY web/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=builder /src/web/dist /usr/share/nginx/html
EXPOSE 80
STOPSIGNAL SIGTERM
