# Construir desde la raíz: docker build -f WM_W/Dockerfile -t wm-w .
FROM eclipse-temurin:17-jdk-alpine AS builder
WORKDIR /app
COPY WM_W/*.java ./src/
RUN javac --release 17 -encoding UTF-8 -d out src/*.java

FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
COPY --from=builder /app/out/ ./
COPY WM_W/ciudades.txt ./WM_W/ciudades.txt

ENV API_CENTRAL_URL=http://localhost:8081 \
    CIUDADES_FILE=WM_W/ciudades.txt

ENTRYPOINT ["java", "WM_W"]