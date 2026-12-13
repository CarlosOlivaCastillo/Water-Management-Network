# WM_Central (+ dashboard web). Construir SIEMPRE desde la raíz del repo:
#   docker build -f WM_Central/Dockerfile -t wm-central .
FROM eclipse-temurin:17-jdk-alpine AS builder
WORKDIR /app
COPY lib/ ./lib/
COPY common/*.java ./common/
COPY WM_Central/*.java ./src/
RUN javac --release 17 -encoding UTF-8 -cp "lib/*" -d out common/*.java src/*.java

FROM eclipse-temurin:17-jre-alpine
ENV TZ=Europe/Madrid
WORKDIR /app
COPY lib/ ./lib/
COPY --from=builder /app/out/ ./

# Variables por defecto (sobreescribibles en compose / Railway / AWS)
ENV PUERTO_CENTRAL=8080 \
    IP_KAFKA=broker \
    PUERTO_KAFKA=29092 \
    PORT=8081 \
    KEYSTORE=/certs/wm-keystore.p12 \
    AUDIT_LOG=/datos/audit.log

EXPOSE 8080 8081

ENTRYPOINT ["sh", "-c", "java -cp '.:lib/*' WM_Central ${PUERTO_CENTRAL} ${IP_KAFKA} ${PUERTO_KAFKA} ${PORT:-8081}"]
