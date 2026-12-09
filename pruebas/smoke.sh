#!/usr/bin/env bash
# Batería de pruebas #12 (Registry), #4, #5, #6 y resiliencia R1.
# Uso (desde la raíz del repo, con el sistema levantado):
#   docker compose up -d --build broker central registry ws01_monitor ws01_engine ws02_monitor ws02_engine && docker compose build fo
#   bash pruebas/smoke.sh
OK=0; KO=0
estado() { curl -s localhost:8081/api/estaciones | grep -o "\"idWS\":\"$1\",\"estado\":\"[A-Z_]*\"" | sed 's/.*estado":"//;s/"//'; }
cuenta() { docker compose logs --since "$1" central 2>/dev/null | grep -c -- "$2"; }
check() { if [ "$2" = "$3" ]; then echo "  ✅ $1 ($2)"; OK=$((OK+1)); else echo "  ❌ $1: esperado '$3', obtenido '$2'"; KO=$((KO+1)); fi; }
web() { curl -s -X POST -d "$1" localhost:8081/api/$2; echo; }
espera_estado() { for i in $(seq 1 $3); do [ "$(estado $1)" = "$2" ] && return; sleep 1; done; }
REG=localhost:8090/registry/ws
codigo() { curl -s -o /dev/null -w '%{http_code}' "$@"; }

echo "== #12 Registry: alta de WS_01 y WS_02 (201, o 409 si ya estaban de una ejecución anterior)"
for ws in WS_01 WS_02; do
  c=$(codigo -X POST $REG -d "{\"idWS\":\"$ws\",\"ubicacion\":\"Parque $ws\",\"ciudad\":\"Alicante\"}")
  [ "$c" = 409 ] && c=201; check "alta $ws" "$c" 201
done
# Los monitores rechazados (NACK) se reinician solos y entran en cuanto la WS existe
espera_estado WS_01 DISPONIBLE 40; espera_estado WS_02 DISPONIBLE 40

echo "== #12 Registry: API REST"
check "alta duplicada" "$(codigo -X POST $REG -d '{"idWS":"WS_01","ciudad":"Alicante"}')" 409
check "alta sin ciudad" "$(codigo -X POST $REG -d '{"idWS":"WS_X"}')" 400
check "alta id no válido" "$(codigo -X POST $REG -d '{"idWS":"WS 1","ciudad":"Alicante"}')" 400
check "GET existente" "$(codigo $REG/WS_01)" 200
check "GET no enseña el hash" "$(curl -s $REG/WS_01 | grep -c -e cred -e token)" 0
check "GET inexistente" "$(codigo $REG/WS_99)" 404
check "PUT ubicación" "$(codigo -X PUT $REG/WS_01 -d '{"ubicacion":"Parque Central - Norte"}')" 200
check "PUT vacío" "$(codigo -X PUT $REG/WS_01 -d '{}')" 400
check "PUT inexistente" "$(codigo -X PUT $REG/WS_99 -d '{"ciudad":"Elche"}')" 404
check "método no permitido" "$(codigo -X PATCH $REG/WS_01)" 405
check "alta temporal" "$(codigo -X POST $REG -d '{"idWS":"WS_TMP","ciudad":"Alicante"}')" 201
check "DELETE" "$(codigo -X DELETE $REG/WS_TMP)" 204
check "DELETE repetido" "$(codigo -X DELETE $REG/WS_TMP)" 404

echo "== Estado inicial"; check "WS_01 disponible" "$(estado WS_01)" DISPONIBLE; check "WS_02 disponible" "$(estado WS_02)" DISPONIBLE

echo "== #4.1 Riego web de 6 s: Central lo inicia y lo para con su temporizador"
T=$(date -u +%FT%TZ); web "idWS=WS_01&accion=START&duracion=6" riego >/dev/null; sleep 2
check "WS_01 regando" "$(estado WS_01)" REGANDO
check "#12 no se puede dar de baja regando" "$(codigo -X DELETE $REG/WS_01)" 409
sleep 7; check "INICIAR enviado" "$(cuenta $T 'Enviado INICIAR_RIEGO#WS_01#6')" 1
check "PARAR al acabar" "$(cuenta $T 'Enviado PARAR_RIEGO#WS_01 ')" 1
check "WS_01 disponible" "$(estado WS_01)" DISPONIBLE

echo "== #4.2 Parar antes de tiempo: no debe llegar un PARAR fantasma"
T=$(date -u +%FT%TZ); web "idWS=WS_01&accion=START&duracion=15" riego >/dev/null; sleep 3
web "idWS=WS_01&accion=STOP" riego >/dev/null; sleep 1; check "WS_01 disponible tras STOP" "$(estado WS_01)" DISPONIBLE
sleep 15; check "solo 1 PARAR en 18 s" "$(cuenta $T 'Enviado PARAR_RIEGO#WS_01 ')" 1

echo "== #4.3 + #5 FO riega WS_02, la web lo para y el FO recibe FIN_RIEGO"
docker rm -f fo_prueba >/dev/null 2>&1
T=$(date -u +%FT%TZ); docker compose run -d --name fo_prueba -e IP_LOCAL=10.9.9.9 fo WS_02 60 >/dev/null 2>&1
espera_estado WS_02 REGANDO 20; check "WS_02 regando por FO" "$(estado WS_02)" REGANDO
check "#5 cabecera ip del FO" "$(cuenta $T '\[KAFKA <- FO_01 @ 10.9.9.9\] START_RIEGO#WS_02')" 1
web "idWS=WS_02&accion=STOP" riego >/dev/null; sleep 3
check "FIN_RIEGO enviado a FO_01" "$(cuenta $T 'FO (FO_01)\] Respuesta enviada: FIN_RIEGO#WS_02')" 1
check "WS_02 disponible" "$(estado WS_02)" DISPONIBLE
docker rm -f fo_prueba >/dev/null 2>&1

echo "== #4.4 Parada de emergencia con 2 riegos"
T=$(date -u +%FT%TZ); web "idWS=ALL&accion=START&duracion=60" riego >/dev/null; sleep 2
check "WS_01 regando" "$(estado WS_01)" REGANDO; check "WS_02 regando" "$(estado WS_02)" REGANDO
web "" emergencia >/dev/null; sleep 2
check "PARAR a WS_01" "$(cuenta $T 'Enviado PARAR_RIEGO#WS_01 ')" 1
check "PARAR a WS_02" "$(cuenta $T 'Enviado PARAR_RIEGO#WS_02 ')" 1
check "sin PARAR#ALL" "$(cuenta $T 'PARAR_RIEGO#ALL')" 0
check "WS_01 disponible" "$(estado WS_01)" DISPONIBLE; check "WS_02 disponible" "$(estado WS_02)" DISPONIBLE

echo "== #6 Reinicio del Monitor: el Engine se reconecta sin rearrancar"
T=$(date -u +%FT%TZ); docker compose restart ws01_monitor >/dev/null 2>&1; sleep 8
check "Engine reconectado como WS_01" "$(docker compose logs --since $T ws01_engine | grep -c 'Conectado al Monitor \[WS_01\]')" 1
check "no rearranca Kafka" "$(docker compose logs --since $T ws01_engine | grep -c 'Iniciando Engine')" 0
espera_estado WS_01 DISPONIBLE 10; check "WS_01 disponible" "$(estado WS_01)" DISPONIBLE

echo "== R1 Caída del Engine (Ctrl+C): FUGA y recuperación"
docker compose stop ws02_engine >/dev/null 2>&1; espera_estado WS_02 FUGA 10; check "WS_02 en FUGA" "$(estado WS_02)" FUGA
docker compose start ws02_engine >/dev/null 2>&1; espera_estado WS_02 DISPONIBLE 20; check "WS_02 recuperada" "$(estado WS_02)" DISPONIBLE

echo "== R1 Caída del Monitor"
docker compose stop ws01_monitor >/dev/null 2>&1; sleep 6; E=$(estado WS_01); echo "  ℹ️  WS_01 con Monitor caído: $E"
docker compose start ws01_monitor >/dev/null 2>&1; espera_estado WS_01 DISPONIBLE 20; check "WS_01 recuperada" "$(estado WS_01)" DISPONIBLE

echo "== R1 Caída de Central"
docker compose restart central >/dev/null 2>&1; sleep 15
check "WS_01 reconectada" "$(estado WS_01)" DISPONIBLE; check "WS_02 reconectada" "$(estado WS_02)" DISPONIBLE

echo; echo "RESULTADO: $OK OK, $KO fallos"
