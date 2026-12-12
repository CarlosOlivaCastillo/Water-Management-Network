#!/usr/bin/env bash
# Comprueba desde un PC del laboratorio que la parte Cloud (#29) responde y dice qué falla.
#
#   bash deploy/comprobar_cloud.sh <IP_CLOUD> [--kafka]
#
# Necesita certs/wm-cert.pem copiado del servidor (scp). Con --kafka, además pide la lista de topics a Kafka
# con un contenedor apache/kafka (comprueba que el broker anuncia la IP buena, no solo que el puerto está abierto).
# Si están definidas, también usa TRUSTSTORE_PASS (abre certs/wm-truststore.p12 con keytool) y REGISTRY_API_KEY.
set -uo pipefail
cd "$(dirname "$0")/.."

IP=""; KAFKA_COMPLETO=0
for a in "$@"; do
  case "$a" in
    --kafka) KAFKA_COMPLETO=1 ;;
    -h|--help) sed -n '2,9p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) IP="$a" ;;
  esac
done
[ -n "$IP" ] || { echo "Uso: bash deploy/comprobar_cloud.sh <IP_CLOUD> [--kafka]"; exit 1; }
PEM="certs/wm-cert.pem"

OK=0; KO=0
bien() { echo -e "  \033[32m[OK]\033[0m $*"; OK=$((OK+1)); }
mal()  { echo -e "  \033[31m[FALLO]\033[0m $*"; KO=$((KO+1)); }
nota() { echo -e "  \033[33m[i]\033[0m $*"; }
codigo() { curl -s -m 6 -o /dev/null -w '%{http_code}' "$@" 2>/dev/null; }
puerto() { timeout 4 bash -c "</dev/tcp/$IP/$1" >/dev/null 2>&1; }

echo "== Comprobando la parte Cloud en $IP"

# Puertos: si no hay TCP, el problema es el Security Group o que el contenedor no está levantado
for p in 3000 8081 8090 8080 9092; do
  if puerto $p; then bien "puerto $p abierto"; else mal "puerto $p cerrado: ¿regla en el Security Group? ¿contenedor parado?"; fi
done

c=$(codigo "http://$IP:3000/")
[ "$c" = "200" ] && bien "Front (panel web) http://$IP:3000 -> $c" || mal "Front http://$IP:3000 -> $c (esperado 200; docker compose logs front)"

c=$(codigo "http://$IP:8081/api/estaciones")
[ "$c" = "200" ] && bien "API_Central /api/estaciones -> $c" || mal "API_Central /api/estaciones -> $c (esperado 200; docker compose logs central)"

c=$(codigo "http://$IP:3000/api/estaciones")
[ "$c" = "200" ] && bien "Front -> API_Central (proxy /api) -> $c" || mal "el Front no llega a API_Central -> $c"

# Registry: solo HTTPS y con nuestro certificado (#15)
if [ ! -f "$PEM" ]; then
  mal "falta $PEM: cópialo del servidor (scp ubuntu@$IP:<repo>/certs/wm-cert.pem certs/)"
else
  if ! openssl x509 -in "$PEM" -noout -text 2>/dev/null | grep -qE "IP Address:${IP//./\\.}([^0-9]|$)"; then
    mal "$PEM no incluye la IP $IP: es de otra IP. En el servidor: ./deploy/ec2_desplegar.sh --solo-ip y vuelve a copiarlo"
  fi
  c=$(codigo --cacert "$PEM" "https://$IP:8090/registry/ws/WS_COMPROBACION")
  if [ "$c" != "000" ]; then
    bien "Registry HTTPS :8090 con $PEM -> $c (404 = no existe esa WS, es lo normal)"
  elif [ "$(codigo -k "https://$IP:8090/registry/ws/WS_COMPROBACION")" != "000" ]; then
    mal "Registry responde, pero NO con el certificado de $PEM (certificado viejo u otra IP): copia el nuevo"
  else
    mal "Registry no responde por HTTPS en :8090 (docker compose logs registry)"
  fi
  # Alta sin clave: con REGISTRY_API_KEY en el servidor tiene que dar 401
  c=$(codigo --cacert "$PEM" -X POST -H 'Content-Type: application/json' -d '{}' "https://$IP:8090/registry/ws")
  if [ "$c" = "401" ]; then bien "alta sin X-Api-Key rechazada (401): altas protegidas"
  else nota "alta sin X-Api-Key -> $c (con REGISTRY_API_KEY en el servidor debería ser 401)"; fi

  # Socket TLS de Central (#16): el certificado tiene que valer para esta IP
  if command -v openssl >/dev/null 2>&1; then
    if echo | timeout 6 openssl s_client -connect "$IP:8080" -CAfile "$PEM" -verify_ip "$IP" -verify_return_error >/dev/null 2>&1; then
      bien "socket TLS de Central :8080 verificado con $PEM"
    else
      mal "el TLS de Central :8080 no se verifica con $PEM (certificado de otra IP o Central caído)"
    fi
  fi
fi

if [ -f certs/wm-truststore.p12 ]; then
  if [ -n "${TRUSTSTORE_PASS:-}" ] && command -v keytool >/dev/null 2>&1; then
    if keytool -list -keystore certs/wm-truststore.p12 -storetype PKCS12 -storepass "$TRUSTSTORE_PASS" >/dev/null 2>&1; then
      bien "certs/wm-truststore.p12 se abre con TRUSTSTORE_PASS"
    else
      mal "certs/wm-truststore.p12 NO se abre con TRUSTSTORE_PASS (el Monitor fallará): copia la del .env del servidor"
    fi
  else
    nota "certs/wm-truststore.p12 está; define TRUSTSTORE_PASS (y ten keytool) para comprobar su contraseña"
  fi
else
  mal "falta certs/wm-truststore.p12 (los Monitores lo necesitan para el TLS)"
fi
[ -n "${REGISTRY_API_KEY:-}" ] || nota "REGISTRY_API_KEY no está definida en este PC: el Monitor no podrá dar altas"

if [ "$KAFKA_COMPLETO" -eq 1 ]; then
  if command -v docker >/dev/null 2>&1; then
    # Si el broker anuncia otra IP (IP_PUBLICA_CLOUD mal en el .env), aquí falla aunque el puerto esté abierto
    if timeout 60 docker run --rm apache/kafka:3.7.0 /opt/kafka/bin/kafka-topics.sh \
         --bootstrap-server "$IP:9092" --list >/dev/null 2>&1; then
      bien "Kafka responde a un cliente real (anuncia bien su dirección)"
    else
      mal "Kafka no atiende a un cliente: revisa IP_PUBLICA_CLOUD en el .env del servidor (KAFKA_CFG_ADVERTISED_LISTENERS)"
    fi
  else
    nota "--kafka necesita Docker en este PC"
  fi
fi

echo "== Resultado: $OK bien, $KO fallos"
[ "$KO" -eq 0 ]
