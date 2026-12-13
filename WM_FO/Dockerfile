# Field Operator (WM_FO). Construir desde la raíz del repo:
#   docker build -f WM_FO/Dockerfile -t wm-fo .
FROM eclipse-temurin:17-jdk-alpine AS builder
WORKDIR /app
COPY lib/ ./lib/
COPY common/*.java ./common/
COPY WM_FO/*.java ./src/
RUN javac --release 17 -encoding UTF-8 -cp "lib/*" -d out common/*.java src/*.java

FROM eclipse-temurin:17-jre-alpine
ENV TZ=Europe/Madrid
WORKDIR /app
COPY lib/ ./lib/
COPY --from=builder /app/out/ ./
# Fichero de lote de pruebas
COPY tareas.txt ./

ENV IP_KAFKA=broker \
    PUERTO_KAFKA=29092 \
    ID_FO=FO_01

ENTRYPOINT ["sh", "-c", "java -cp '.:lib/*' WM_FO ${IP_KAFKA} ${PUERTO_KAFKA} ${ID_FO} \"$@\"", "--"]
