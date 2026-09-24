FROM node:18 AS build
ENV ARIANG_RPC_PROXY_PATH=/rpc-proxy
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm install
COPY . .
RUN npm run build

FROM node:18-alpine
ENV ARIANG_RPC_PROXY_PATH=/rpc-proxy
WORKDIR /app
COPY server ./server
COPY --from=build /app/dist ./dist
CMD ["node", "server/index.js"]
