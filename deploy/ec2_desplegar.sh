#!/usr/bin/env bash
# Despliegue de la parte Cloud de la R2 en una instancia AWS EC2 con Ubuntu (#29).
# Kafka + WM_Central/API_Central + WM_Registry + Front, todo con Docker (docker-compose.cloud.yml).
#
# Se ejecuta DENTRO de la instancia, desde la raíz del repo clonado. Se puede repetir sin miedo (idempotente):
#   ./deploy/ec2_desplegar.sh                 # detecta la IP pública (metadatos de EC2)
#   ./deploy/ec2_desplegar.sh 54.12.34.56     # o se la das tú
#   ./deploy/ec2_desplegar.sh --solo-ip [IP]  # cambió la IP (AWS Academy sin Elastic IP): certificados nuevos y recrear
#
# Qué hace: (a) Docker, docker compose v2 y git  (b) 2 GB de swap  (c) IP pública  (d) .env con claves aleatorias
#           (e) certificados con la IP (keytool desde un contenedor: la instancia no necesita Java)
#           (f) docker compose up  (g) comprobaciones  (h) resumen con lo que hay que llevar a los PCs del laboratorio
set -euo pipefail

cd "$(dirname "$0")/.."
RAIZ="$(pwd)"
COMPOSE_FILE="docker-compose.cloud.yml"
ENV_FILE=".env"
SERVICIOS="broker central registry front"
IMAGEN_JAVA="eclipse-temurin:17-jre"

info()  { echo -e "\n\033[1;34m==>\033[0m $*"; }
ok()    { echo -e "  \033[32m[OK]\033[0m $*"; }
aviso() { echo -e "  \033[33m[AVISO]\033[0m $*"; }
fallo() { echo -e "  \033[31m[FALLO]\033[0m $*"; }
morir() { echo -e "\n\033[31m[ERROR]\033[0m $*" >&2; exit 1; }

uso() {
  sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'
  exit "${1:-0}"
}

# ---------------------------------------------------------------- argumentos
SOLO_IP=0
IP_ARG=""
while [ $# -gt 0 ]; do
  case "$1" in
    --solo-ip) SOLO_IP=1; if [ $# -gt 1 ] && [[ "$2" != -* ]]; then IP_ARG="$2"; shift; fi ;;
    -h|--help) uso 0 ;;
    -*) echo "Opción desconocida: $1"; uso 1 ;;
    *) IP_ARG="$1" ;;
  esac
  shift
done

es_ipv4() { [[ "$1" =~ ^([0-9]{1,3}\.){3}[0-9]{1,3}$ ]]; }
if [ -n "$IP_ARG" ] && ! es_ipv4 "$IP_ARG"; then
  morir "'$IP_ARG' no parece una IPv4 (ej. 54.12.34.56)"
fi

[ -f "$COMPOSE_FILE" ] || morir "No encuentro $COMPOSE_FILE. Ejecuta el script desde el repo clonado."

if [ "$(id -u)" -eq 0 ]; then SUDO=""; else SUDO="sudo"; fi

# Dueño real de los ficheros: con "sudo ./deploy/..." es SUDO_USER, no root. Si .env, certs/ o datos/
# se quedan de root, la siguiente ejecución sin sudo (p. ej. --solo-ip) no puede ni leer el .env.
if [ "$(id -u)" -eq 0 ] && [ -n "${SUDO_USER:-}" ] && [ "$SUDO_USER" != "root" ]; then
  DUENO_UID="$(id -u "$SUDO_USER")"; DUENO_GID="$(id -g "$SUDO_USER")"
else
  DUENO_UID="$(id -u)"; DUENO_GID="$(id -g)"
fi

# Deja .env, certs/ y datos/ con el dueño real (solo lo que no lo tenga ya)
reclamar_ficheros() {
  local f
  for f in "$ENV_FILE" certs datos; do
    [ -e "$f" ] || continue
    if [ -n "$(find "$f" \( ! -uid "$DUENO_UID" -o ! -gid "$DUENO_GID" \) -print -quit 2>/dev/null)" ]; then
      $SUDO chown -R "$DUENO_UID:$DUENO_GID" "$f" || aviso "No pude cambiar el dueño de $f a $DUENO_UID:$DUENO_GID"
    fi
  done
}
# Con sudo, al salir (bien o mal): sed -i y keytool habrán creado ficheros de root
if [ "$(id -u)" -eq 0 ] && [ "$DUENO_UID" -ne 0 ]; then trap reclamar_ficheros EXIT; fi

# ---------------------------------------------------------------- (a) Docker, compose v2 y git
instalar_paquetes() {
  local falta=()
  command -v docker >/dev/null 2>&1 || falta+=(docker.io)
  command -v git    >/dev/null 2>&1 || falta+=(git)
  command -v curl   >/dev/null 2>&1 || falta+=(curl)
  command -v openssl >/dev/null 2>&1 || falta+=(openssl)
  if command -v docker >/dev/null 2>&1 && ! docker compose version >/dev/null 2>&1 \
     && ! $SUDO docker compose version >/dev/null 2>&1; then
    falta+=(docker-compose-v2)
  elif ! command -v docker >/dev/null 2>&1; then
    falta+=(docker-compose-v2)
  fi

  if [ ${#falta[@]} -eq 0 ]; then
    ok "Docker, docker compose, git, curl y openssl ya están instalados"
  else
    info "Instalando con apt: ${falta[*]}"
    $SUDO apt-get update -qq
    if ! $SUDO env DEBIAN_FRONTEND=noninteractive apt-get install -y -qq "${falta[@]}"; then
      # En Ubuntu antiguos el plugin se llama docker-compose-plugin y viene del repo de Docker
      morir "apt no pudo instalar ${falta[*]}. Con Ubuntu 22.04/24.04 funciona; en otros instala docker compose v2 a mano."
    fi
    ok "Instalado: ${falta[*]}"
  fi

  # Solo si Docker no responde ya (sin sudo innecesario)
  docker info >/dev/null 2>&1 || $SUDO systemctl enable --now docker >/dev/null 2>&1 || true
  # Para no tener que poner sudo la próxima vez (vale desde el siguiente inicio de sesión)
  if [ -n "$SUDO" ] && ! id -nG "$USER" | grep -qw docker; then
    $SUDO usermod -aG docker "$USER" || true
    aviso "Añadido $USER al grupo docker (vale al volver a entrar por SSH). Mientras, el script usa sudo."
  fi
}

# docker sin sudo si se puede (grupo docker); si no, con sudo
elegir_docker() {
  if docker info >/dev/null 2>&1; then DOCKER="docker"; else DOCKER="$SUDO docker"; fi
  $DOCKER info >/dev/null 2>&1 || morir "Docker no responde. Prueba: sudo systemctl start docker"
  $DOCKER compose version >/dev/null 2>&1 || morir "Falta el plugin docker compose v2 (paquete docker-compose-v2)"
}

compose() { $DOCKER compose -f "$COMPOSE_FILE" --env-file "$ENV_FILE" "$@"; }

# ---------------------------------------------------------------- (b) swap
crear_swap() {
  if [ -n "$(swapon --show --noheadings 2>/dev/null)" ]; then
    ok "Ya hay swap: $(swapon --show --noheadings | awk '{print $1" ("$3")"}' | paste -sd' ')"
    return
  fi
  info "Creando 2 GB de swap en /swapfile (Kafka + 2 JVM + Node no caben holgados en 1-2 GB de RAM)"
  if [ ! -f /swapfile ]; then
    $SUDO fallocate -l 2G /swapfile 2>/dev/null || $SUDO dd if=/dev/zero of=/swapfile bs=1M count=2048 status=none
    $SUDO chmod 600 /swapfile
    $SUDO mkswap /swapfile >/dev/null
  fi
  $SUDO swapon /swapfile
  grep -q '^/swapfile ' /etc/fstab || echo '/swapfile none swap sw 0 0' | $SUDO tee -a /etc/fstab >/dev/null
  ok "Swap activo (y en /etc/fstab: sobrevive a reinicios)"
}

# ---------------------------------------------------------------- (c) IP pública
detectar_ip() {
  local token ip=""
  # IMDSv2 (el que AWS deja activo por defecto): primero un token, luego la IP
  token=$(curl -s -m 2 -X PUT "http://169.254.169.254/latest/api/token" \
            -H "X-aws-ec2-metadata-token-ttl-seconds: 60" 2>/dev/null || true)
  if [ -n "$token" ]; then
    ip=$(curl -s -m 2 -H "X-aws-ec2-metadata-token: $token" \
           "http://169.254.169.254/latest/meta-data/public-ipv4" 2>/dev/null || true)
  fi
  if ! es_ipv4 "$ip"; then
    ip=$(curl -s -m 5 https://checkip.amazonaws.com 2>/dev/null | tr -d '[:space:]' || true)
  fi
  es_ipv4 "$ip" && echo "$ip"
}

# ---------------------------------------------------------------- (d) .env
leer_var() {
  [ -f "$ENV_FILE" ] || return 0
  # Antes un "Permission denied" se tragaba y la variable salía vacía (claves "nuevas", IP perdida...)
  [ -r "$ENV_FILE" ] || morir "No puedo leer $ENV_FILE (dueño: $(stat -c %U "$ENV_FILE" 2>/dev/null)). Prueba: sudo chown $(id -un) $ENV_FILE"
  grep -E "^$1=" "$ENV_FILE" | tail -n1 | cut -d= -f2- || true
}

poner_var() {   # sustituye la línea si existe; si no, la añade
  local clave="$1" valor="$2"
  if grep -qE "^$clave=" "$ENV_FILE"; then
    sed -i "s|^$clave=.*|$clave=$valor|" "$ENV_FILE"
  else
    echo "$clave=$valor" >> "$ENV_FILE"
  fi
}

aleatoria() {   # solo [0-9a-f]: sin caracteres que líen al .env, a sed o a PowerShell
  if command -v openssl >/dev/null 2>&1; then openssl rand -hex 24
  else head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n'; fi
}

CLAVES_NUEVAS=0
preparar_env() {
  if [ -f "$ENV_FILE" ]; then
    ok ".env ya existe: conservo las claves y solo actualizo la IP"
  else
    info "Creando $ENV_FILE (claves aleatorias; no se sube a GitHub)"
    : > "$ENV_FILE"
  fi
  chmod 600 "$ENV_FILE"
  poner_var IP_PUBLICA_CLOUD "$IP"
  local v
  for clave in KEYSTORE_PASS TRUSTSTORE_PASS REGISTRY_API_KEY; do
    v=$(leer_var "$clave")
    # Las de la plantilla (cambiar_...) cuentan como no puestas
    if [ -z "$v" ] || [[ "$v" == cambiar_* ]]; then
      poner_var "$clave" "$(aleatoria)"; CLAVES_NUEVAS=1
      ok "$clave generada"
    fi
  done
  [ -n "$(leer_var TOKEN_TTL_MIN)" ] || poner_var TOKEN_TTL_MIN 1440
  KEYSTORE_PASS=$(leer_var KEYSTORE_PASS)
  TRUSTSTORE_PASS=$(leer_var TRUSTSTORE_PASS)
  REGISTRY_API_KEY=$(leer_var REGISTRY_API_KEY)
  TOKEN_TTL_MIN=$(leer_var TOKEN_TTL_MIN)
}

# ---------------------------------------------------------------- (e) certificados
CERTS_NUEVOS=0
# Borra sin sudo si se puede; sudo solo para ficheros de root de un despliegue anterior
# (si no, un usuario cuyo sudo pide contraseña se quedaría parado aquí aunque los ficheros sean suyos)
borrar() { rm -rf "$@" 2>/dev/null || $SUDO rm -rf "$@"; }
ip_en_certificado() {
  [ -f certs/wm-cert.pem ] && openssl x509 -in certs/wm-cert.pem -noout -text 2>/dev/null | grep -qE "IP Address:${IP//./\\.}([^0-9]|$)"
}

generar_certificados() {
  # Si se hizo un "up" sin certificados, Docker crea certs/wm-keystore.p12 como DIRECTORIO vacío
  # (bind mount de un fichero que no existe) y Central no arranca. Se borra y se genera bien.
  if [ -d certs/wm-keystore.p12 ]; then
    aviso "certs/wm-keystore.p12 es un directorio (lo creó Docker en un up anterior): lo borro"
    borrar certs/wm-keystore.p12
  fi

  local motivo=""
  if [ "$SOLO_IP" -eq 1 ];                 then motivo="--solo-ip"
  elif [ ! -f certs/wm-keystore.p12 ];     then motivo="no hay keystore"
  elif [ ! -f certs/wm-truststore.p12 ];   then motivo="no hay truststore"
  elif ! ip_en_certificado;                then motivo="la IP $IP no está en el certificado"
  elif [ "$CLAVES_NUEVAS" -eq 1 ];         then motivo="claves nuevas en el .env"
  fi
  if [ -z "$motivo" ]; then
    ok "Certificados válidos para $IP (no se regeneran: los PCs pueden seguir con su truststore)"
    return
  fi

  info "Generando certificados para $IP ($motivo) con keytool de $IMAGEN_JAVA"
  # Marcador ANTES de tocar nada: si esto o el "up" fallan, la siguiente ejecución recrea igualmente
  # Central y Registry (si no, seguirían con el keystore viejo montado aunque la IP ya no "cambie")
  poner_var CERTS_PENDIENTES 1
  # Ficheros de root de un despliegue anterior: el contenedor corre con nuestro usuario y no podría borrarlos
  borrar certs/wm-keystore.p12 certs/wm-truststore.p12 certs/wm-cert.pem
  # Con el uid del dueño real: con sudo, $(id -u) es 0 y los certificados quedarían de root
  $DOCKER run --rm --user "$DUENO_UID:$DUENO_GID" -e HOME=/tmp \
    -e KEYSTORE_PASS="$KEYSTORE_PASS" -e TRUSTSTORE_PASS="$TRUSTSTORE_PASS" \
    -v "$RAIZ/certs:/certs" "$IMAGEN_JAVA" bash /certs/generar.sh "$IP" \
    || morir "No se pudieron generar los certificados"
  [ -f certs/wm-keystore.p12 ] || morir "certs/wm-keystore.p12 no es un fichero tras generarlo"
  ip_en_certificado || morir "El certificado generado no incluye la IP $IP"
  CERTS_NUEVOS=1
  ok "certs/wm-keystore.p12 (servidor), certs/wm-truststore.p12 y certs/wm-cert.pem (para los PCs)"
}

# ---------------------------------------------------------------- (f) levantar
levantar() {
  mkdir -p datos
  # Despliegue anterior cortado tras regenerar: los PCs aún no tienen ese truststore (lo avisa el resumen)
  if [ "$(leer_var CERTS_PENDIENTES)" = "1" ]; then CERTS_NUEVOS=1; fi
  if [ "$CERTS_NUEVOS" -eq 1 ] || [ "$SOLO_IP" -eq 1 ]; then
    # Los contenedores tienen montado el keystore viejo (otro inodo) y Kafka anuncia la IP vieja: hay que recrearlos
    info "Levantando y recreando los contenedores (certificados o IP nuevos)"
    compose up -d --build --force-recreate
    # Solo aquí, con el up terminado bien (set -e corta antes si falla), se quita el marcador
    poner_var CERTS_PENDIENTES 0
  else
    info "Levantando los contenedores (docker compose up -d --build)"
    compose up -d --build
  fi
}

# ---------------------------------------------------------------- (g) comprobaciones
ERRORES=0
http_code() { curl -s -m 5 -o /dev/null -w '%{http_code}' "$@" || true; }
puerto_abierto() { timeout 3 bash -c "</dev/tcp/$1/$2" >/dev/null 2>&1; }

esperar() {   # esperar <descripción> <segundos> <comando...>
  # Por tiempo y no por intentos: la comprobación de Kafka tarda varios segundos en cada intento
  local desc="$1" fin=$((SECONDS + $2)); shift 2
  while :; do
    if "$@"; then ok "$desc"; return 0; fi
    [ "$SECONDS" -lt "$fin" ] || break
    sleep 1
  done
  fallo "$desc"; ERRORES=$((ERRORES+1)); return 1
}

servicio_en_marcha() { compose ps --status running --services 2>/dev/null | grep -qx "$1"; }
front_ok()    { [ "$(http_code http://localhost:3000/)" = "200" ]; }
api_ok()      { [ "$(http_code http://localhost:8081/api/estaciones)" = "200" ]; }
registry_ok() { local c; c=$(http_code --cacert certs/wm-cert.pem https://localhost:8090/registry/ws/WS_COMPROBACION); [ "$c" != "000" ]; }
# El puerto 9092 no basta: docker-proxy lo acepta en cuanto existe el contenedor, aunque Kafka no haya
# arrancado. Se pide la lista de topics desde dentro del broker por el listener interno (29092), que
# anuncia broker:29092; el de 9092 anuncia la IP pública y desde dentro de la instancia puede no llegar.
kafka_ok()    {
  timeout 30 $DOCKER compose -f "$COMPOSE_FILE" --env-file "$ENV_FILE" exec -T broker \
    /opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --list >/dev/null 2>&1
}

comprobar() {
  info "Comprobando (Kafka y las JVM tardan un poco en arrancar)"
  for s in $SERVICIOS; do esperar "contenedor $s en marcha" 30 servicio_en_marcha "$s" || true; done
  esperar "Kafka responde (kafka-topics --list dentro del broker)" 120 kafka_ok || true
  esperar "Kafka acepta conexiones en :9092" 10 puerto_abierto 127.0.0.1 9092 || true
  esperar "API_Central responde en :8081/api/estaciones" 90 api_ok || true
  esperar "Front responde en :3000" 60 front_ok || true
  esperar "Registry responde por HTTPS en :8090 con certs/wm-cert.pem" 60 registry_ok || true
  if [ "$ERRORES" -gt 0 ]; then
    aviso "Algo no arrancó. Mira los logs: $DOCKER compose -f $COMPOSE_FILE logs --tail 50 <broker|central|registry|front>"
  fi
}

# ---------------------------------------------------------------- (h) resumen
resumen() {
  cat <<EOF

==============================================================================
 PARTE CLOUD DESPLEGADA EN $IP $( [ "$ERRORES" -eq 0 ] && echo "(todo OK)" || echo "(CON $ERRORES FALLOS, ver arriba)" )
==============================================================================
 Panel web (Front):   http://$IP:3000
 API_Central:         http://$IP:8081/api/estaciones
 Registry (HTTPS):    https://$IP:8090/registry/ws/<ID>
 Socket de Central:   $IP:8080 (TLS)        Kafka: $IP:9092

 COPIAR A LOS PCs DEL LABORATORIO (por scp, nunca por GitHub):
   - certs/wm-truststore.p12  -> carpeta certs/ del repo en el PC de estaciones
   - certs/wm-cert.pem        -> para comprobar con deploy/comprobar_cloud.sh (o .ps1)
   Desde el PC:  scp -i labsuser.pem ubuntu@$IP:$RAIZ/certs/wm-truststore.p12 certs/
                 scp -i labsuser.pem ubuntu@$IP:$RAIZ/certs/wm-cert.pem certs/
   - REGISTRY_API_KEY = $REGISTRY_API_KEY
   - TRUSTSTORE_PASS  = $TRUSTSTORE_PASS
   (los dos están en $RAIZ/.env; no los subas a GitHub)

 VARIABLES EN LOS PCs (PowerShell), antes de los docker compose de lab-ws / lab-fo:
   \$env:IP_CENTRAL="$IP"; \$env:IP_KAFKA="$IP"; \$env:IP_REGISTRY="$IP"
   \$env:API_CENTRAL_URL="http://$IP:8081"
   \$env:REGISTRY_API_KEY="$REGISTRY_API_KEY"; \$env:TRUSTSTORE_PASS="$TRUSTSTORE_PASS"
   \$env:IP_LOCAL="<IP de ese PC>"
   Comprobar desde el PC:  bash deploy/comprobar_cloud.sh $IP   |   .\\deploy\\comprobar_cloud.ps1 $IP

 SECURITY GROUP de la instancia: entrada TCP 8080, 8081, 8090, 3000 y 9092 (y 22 para SSH).
 IP: en AWS Academy la IP pública cambia al parar el laboratorio. Usa una Elastic IP o, si cambia:
   ./deploy/ec2_desplegar.sh --solo-ip      (certificados nuevos: vuelve a copiar wm-truststore.p12 a los PCs)

 Logs:        $DOCKER compose -f $COMPOSE_FILE logs -f central
 Auditoría:   tail -f datos/audit.log    |   curl -s 'http://$IP:8081/api/auditoria?limit=20'
 Resiliencia: $DOCKER compose -f $COMPOSE_FILE stop front   (y luego start front)
==============================================================================
EOF
  if [ "$CERTS_NUEVOS" -eq 1 ]; then
    echo " OJO: los certificados son NUEVOS. El truststore antiguo de los PCs ya no vale."
  fi
}

# ---------------------------------------------------------------- principal
if [ "$SOLO_IP" -eq 0 ]; then
  info "(a) Docker, docker compose y git"
  instalar_paquetes
fi
elegir_docker
ok "Docker: $($DOCKER --version)  |  $($DOCKER compose version --short 2>/dev/null || true)"

if [ "$SOLO_IP" -eq 0 ]; then
  info "(b) Swap"
  crear_swap
fi

info "(c) IP pública"
if [ -n "$IP_ARG" ]; then IP="$IP_ARG"; ok "IP indicada: $IP"
else
  IP="$(detectar_ip || true)"
  [ -n "$IP" ] || morir "No pude averiguar la IP pública. Pásala como argumento: $0 <IP>"
  ok "IP detectada: $IP"
fi
# .env/certs de root de una ejecución anterior con sudo: recuperarlos antes de leer el .env
# (y, con sudo, que keytool, que corre con el uid real, pueda escribir en certs/)
reclamar_ficheros
IP_ANTERIOR="$(leer_var IP_PUBLICA_CLOUD)"
if [ -n "$IP_ANTERIOR" ] && [ "$IP_ANTERIOR" != "$IP" ]; then
  aviso "La IP ha cambiado ($IP_ANTERIOR -> $IP): se regeneran certificados y se recrean los contenedores"
  SOLO_IP=1
fi

info "(d) Fichero .env"
preparar_env

info "(e) Certificados"
generar_certificados

info "(f) Contenedores"
levantar

info "(g) Comprobaciones"
comprobar

resumen
[ "$ERRORES" -eq 0 ]
