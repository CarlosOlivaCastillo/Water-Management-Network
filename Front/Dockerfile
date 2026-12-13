# Front web (Node.js + Express). Construir desde la raíz del repo:
#   docker build -f Front/Dockerfile -t wm-front .
FROM node:20-alpine
ENV TZ=Europe/Madrid
WORKDIR /app
COPY Front/package.json Front/package-lock.json ./
RUN npm ci --omit=dev
COPY Front/server.js ./
COPY Front/public/ ./public/

ENV PUERTO_FRONT=3000 \
    API_CENTRAL_URL=http://central:8081

EXPOSE 3000
USER node
CMD ["node", "server.js"]
