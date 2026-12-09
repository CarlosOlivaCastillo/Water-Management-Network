#!/usr/bin/env bash
# Genera el certificado autofirmado de la práctica (decisión D4) con keytool (viene con Java).
#
#   bash certs/generar.sh                  -> válido para localhost y los nombres de Docker (registry, central)
#   bash certs/generar.sh 54.12.34.56      -> además, para esa IP (la pública de AWS o la del PC 1 del laboratorio)
#
# Crea en certs/:
#   wm-keystore.p12    clave privada + certificado. SOLO en el servidor (Registry, y Central en la #16). No se sube a GitHub.
#   wm-truststore.p12  solo el certificado. Se copia a los PCs de las estaciones: es lo que le dice al Monitor de quién fiarse.
#   wm-cert.pem        el mismo certificado en texto, para curl --cacert.
#
# El cliente comprueba que el nombre o la IP a la que se conecta está DENTRO del certificado (SAN).
# Por eso, si cambia la IP del servidor, hay que volver a generar y volver a repartir el truststore.
set -euo pipefail
cd "$(dirname "$0")"
CLAVE_KS="${KEYSTORE_PASS:-watermanagement}"
CLAVE_TS="${TRUSTSTORE_PASS:-watermanagement}"

SAN="dns:localhost,dns:registry,dns:central,ip:127.0.0.1"
for h in "$@"; do
  if [[ "$h" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then SAN="$SAN,ip:$h"; else SAN="$SAN,dns:$h"; fi
done

rm -f wm-keystore.p12 wm-truststore.p12 wm-cert.pem
keytool -genkeypair -alias wm -keyalg RSA -keysize 2048 -validity 365 \
  -dname "CN=WaterManagement, OU=Sistemas Distribuidos, O=UA, C=ES" -ext "SAN=$SAN" \
  -storetype PKCS12 -keystore wm-keystore.p12 -storepass "$CLAVE_KS"
keytool -exportcert -alias wm -keystore wm-keystore.p12 -storepass "$CLAVE_KS" -rfc -file wm-cert.pem
keytool -importcert -alias wm -file wm-cert.pem -noprompt \
  -storetype PKCS12 -keystore wm-truststore.p12 -storepass "$CLAVE_TS"
chmod 644 wm-keystore.p12 wm-truststore.p12 wm-cert.pem   # los contenedores los leen por un volumen
echo "OK -> certs/wm-keystore.p12 (servidor), certs/wm-truststore.p12 y certs/wm-cert.pem (clientes)"
echo "Válido para: $SAN"
