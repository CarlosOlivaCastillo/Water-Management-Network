# WM_Registry (API REST de alta/baja de estaciones). Construir SIEMPRE desde la raíz del repo:
#   docker build -f WM_Registry/Dockerfile -t wm-registry .
FROM eclipse-temurin:17-jdk-alpine AS builder
WORKDIR /app
COPY lib/ ./lib/
COPY common/*.java ./common/
COPY WM_Registry/*.java ./src/
RUN javac --release 17 -encoding UTF-8 -cp "lib/*" -d out common/*.java src/*.java

FROM eclipse-temurin:17-jre-alpine
ENV TZ=Europe/Madrid
WORKDIR /app
COPY lib/ ./lib/
COPY --from=builder /app/out/ ./

# /certs se monta desde la carpeta certs/ del repo (bash certs/generar.sh).
# RUTA_BD debe apuntar al MISMO fichero que usa WM_Central (volumen compartido, decisión D2)
ENV PUERTO_REGISTRY=8090 \
    RUTA_BD=/datos/watermanagement.db \
    KEYSTORE=/certs/wm-keystore.p12 \
    AUDIT_LOG=/datos/audit.log \
    TOKEN_TTL_MIN=1440

# B4: REGISTRY_API_KEY (clave de alta, cabecera X-Api-Key) NO se fija en la imagen: es un secreto y llega por
# entorno (compose). Sin ella el Registry arranca igual pero avisa de que las altas quedan sin proteger.
# B3: TOKEN_TTL_MIN = minutos de vida de cada token (0 = no caducan).

EXPOSE 8090

# -Djdk.net.hosts.file=/etc/hosts: el HttpsServer de Java resuelve el NOMBRE de la IP de cada cliente al aceptar
# la conexión (DNS inverso). Con clientes de fuera (PCs del laboratorio, proxy de Docker) esa consulta puede tardar
# hasta 5 s por conexión, lo mismo que espera el Monitor: "WM_Registry no responde". El Registry no se conecta a
# nada por nombre, así que se resuelve solo con /etc/hosts y cada petición tarda milisegundos.
ENTRYPOINT ["sh", "-c", "java -Djdk.net.hosts.file=/etc/hosts -cp '.:lib/*' WM_Registry ${PUERTO_REGISTRY} ${RUTA_BD}"]
