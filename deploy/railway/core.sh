#!/usr/bin/env bash
# Arranque del servicio "core" en Railway: WM_Registry y WM_Central en el mismo contenedor.
# Si cualquiera de los dos muere, el contenedor termina y Railway lo reinicia (restart policy).
set -u
mkdir -p /certs /datos

# El keystore llega en base64 por variable (Railway construye desde GitHub y el certificado NO está allí)
if [ -n "${KEYSTORE_B64:-}" ]; then
  echo "$KEYSTORE_B64" | base64 -d > /certs/wm-keystore.p12 || { echo "[CORE] KEYSTORE_B64 no es base64 válido"; exit 1; }
fi
if [ ! -s /certs/wm-keystore.p12 ]; then
  echo "[CORE] Falta el keystore: define KEYSTORE_B64 (base64 -w0 certs/wm-keystore.p12) y KEYSTORE_PASS"
  exit 1
fi

# Registry: sin DNS inverso por conexión (ver WM_Registry/Dockerfile). En segundo plano.
java -Djdk.net.hosts.file=/etc/hosts -cp '/app/registry:/app/lib/*' \
     WM_Registry "$PUERTO_REGISTRY" "$RUTA_BD" &
PID_REGISTRY=$!

# Central: socket TLS + API_Central. Sin terminal en Railway: su consola queda inactiva (no pasa nada).
java -cp '/app/central:/app/lib/*' \
     WM_Central "$PUERTO_CENTRAL" "$IP_KAFKA" "$PUERTO_KAFKA" "$PUERTO_API" < /dev/null &
PID_CENTRAL=$!

trap 'kill $PID_REGISTRY $PID_CENTRAL 2>/dev/null' TERM INT
wait -n $PID_REGISTRY $PID_CENTRAL
echo "[CORE] Un proceso ha terminado: se para el contenedor para que Railway lo reinicie"
kill $PID_REGISTRY $PID_CENTRAL 2>/dev/null
exit 1
