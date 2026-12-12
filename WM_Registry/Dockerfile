# WM_Registry (API REST de alta/baja de estaciones). Construir SIEMPRE desde la raíz del repo:
#   docker build -f WM_Registry/Dockerfile -t wm-registry .
FROM eclipse-temurin:17-jdk-alpine AS builder
WORKDIR /app
COPY lib/ ./lib/
COPY common/*.java ./common/
COPY WM_Registry/*.java ./src/
RUN javac --release 17 -encoding UTF-8 -cp "lib/*" -d out common/*.java src/*.java

FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
COPY lib/ ./lib/
COPY --from=builder /app/out/ ./

# /certs se monta desde la carpeta certs/ del repo (bash certs/generar.sh).
# RUTA_BD debe apuntar al MISMO fichero que usa WM_Central (volumen compartido, decisión D2)
ENV PUERTO_REGISTRY=8090 \
    RUTA_BD=/datos/watermanagement.db \
    KEYSTORE=/certs/wm-keystore.p12 \
    AUDIT_LOG=/datos/audit.log

EXPOSE 8090

ENTRYPOINT ["sh", "-c", "java -cp '.:lib/*' WM_Registry ${PUERTO_REGISTRY} ${RUTA_BD}"]
