#!/usr/bin/env bash
# Batería de pruebas #12 y #15 (Registry HTTPS + menú del Monitor), #22 (Front), #23 (clima), #4, #5, #6 y resiliencia R1.
# Necesita curl, python3 y los certificados (bash certs/generar.sh).
# Uso (desde la raíz del repo, con el sistema levantado):
#   docker compose up -d --build broker central registry front ws01_monitor ws01_engine ws02_monitor ws02_engine && docker compose build fo
#   bash pruebas/smoke.sh
OK=0; KO=0
estado() { curl -s localhost:8081/api/estaciones | grep -o "\"idWS\":\"$1\",\"estado\":\"[A-Z_]*\"" | sed 's/.*estado":"//;s/"//'; }
cuenta() { docker compose logs --since "$1" central 2>/dev/null | grep -c -- "$2"; }
check() { if [ "$2" = "$3" ]; then echo "  ✅ $1 ($2)"; OK=$((OK+1)); else echo "  ❌ $1: esperado '$3', obtenido '$2'"; KO=$((KO+1)); fi; }
web() { curl -s -X POST -d "$1" localhost:3000/api/$2; echo; }   # las órdenes del panel pasan por el Front (#22)
espera_estado() { for i in $(seq 1 $3); do [ "$(estado $1)" = "$2" ] && return; sleep 1; done; }
REG=https://localhost:8090/registry/ws
codigo() { curl -s -m 5 --cacert certs/wm-cert.pem -o /dev/null -w '%{http_code}' "$@"; }   # 000 = no hubo conexión
menu() { python3 "$(dirname "$0")/tecla.py" "$1" "$2"; }   # escribe una opción en el menú de un Monitor
campo() { curl -s localhost:8081/api/estaciones | grep -o "{\"idWS\":\"$1\"[^}]*}" | grep -o "\"$2\":[^,}]*" | sed 's/.*://;s/"//g'; }   # campo WS_01 motivo
alerta() { curl -s -o /dev/null -w '%{http_code}' -X "$1" localhost:8081/api/alertas/$2; }   # alerta PUT|DELETE WS_01 (lo que hará WM_W)
cred() { docker exec "$1" sh -c "test -s /cred/cred_$2.txt && echo si || echo no"; }

echo "== #15 Los monitores (AUTO_ALTA) se dan de alta solos por HTTPS y guardan su credencial"
espera_estado WS_01 DISPONIBLE 60; espera_estado WS_02 DISPONIBLE 60
for n in 1 2; do
  check "WS_0$n registrada" "$(codigo $REG/WS_0$n)" 200
  check "WS_0$n tiene cred_WS_0$n.txt" "$(cred ws0${n}_monitor WS_0$n)" si
done

echo "== #15 Solo HTTPS y solo con nuestro certificado"
check "HTTP plano rechazado" "$(curl -s -m 5 -o /dev/null -w '%{http_code}' http://localhost:8090/registry/ws/WS_01)" 000
check "HTTPS sin fiarse del certificado" "$(curl -s -m 5 -o /dev/null -w '%{http_code}' $REG/WS_01)" 000

echo "== #15 Menú del Monitor WS_02: baja, alta y autenticar"
menu ws02_monitor 2; sleep 2
check "baja: ya no está en Registry" "$(codigo $REG/WS_02)" 404
check "baja: credencial borrada" "$(cred ws02_monitor WS_02)" no
check "baja: Central ya no la tiene" "$(estado WS_02)" ""
menu ws02_monitor 3; sleep 4
check "autenticar sin alta no conecta" "$(estado WS_02)" ""
menu ws02_monitor 1; sleep 4
check "alta: registrada" "$(codigo $REG/WS_02)" 200
check "alta: credencial guardada" "$(cred ws02_monitor WS_02)" si
check "alta sin autenticar: no conectada" "$(estado WS_02)" DESCONECTADA
menu ws02_monitor 3; espera_estado WS_02 DISPONIBLE 10
check "autenticar: conectada" "$(estado WS_02)" DISPONIBLE

echo "== #12 Registry: API REST"
check "alta duplicada" "$(codigo -X POST $REG -d '{"idWS":"WS_01","ciudad":"Alicante"}')" 409
check "alta sin ciudad" "$(codigo -X POST $REG -d '{"idWS":"WS_X"}')" 400
check "ubicación con '#' (separador del protocolo)" "$(codigo -X PUT $REG/WS_01 -d '{"ubicacion":"a#b"}')" 400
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

echo "== #22 Front en Node: sirve el panel y consume API_Central"
check "panel" "$(curl -s -o /dev/null -w '%{http_code}' localhost:3000/)" 200
check "el panel es el HTML" "$(curl -s localhost:3000/ | grep -c '<title>Water Management Network')" 1
check "/api por el Front = API_Central" "$(curl -s localhost:3000/api/estaciones | grep -o '"idWS":"[A-Z_0-9]*"' | sort | tr -d '\n')" "$(curl -s localhost:8081/api/estaciones | grep -o '"idWS":"[A-Z_0-9]*"' | sort | tr -d '\n')"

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

echo "== #23.1 Alerta de clima con la WS disponible: FUERA_DE_SERVICIO (CLIMA) y orden de parada"
T=$(date -u +%FT%TZ); check "PUT alerta" "$(alerta PUT WS_01)" 200; sleep 1
check "WS_01 fuera de servicio" "$(estado WS_01)" FUERA_DE_SERVICIO; check "motivo CLIMA" "$(campo WS_01 motivo)" CLIMA
check "orden de parada enviada" "$(cuenta $T 'Enviado PARAR_RIEGO#WS_01 ')" 1
web "idWS=WS_01&accion=START&duracion=5" riego >/dev/null; sleep 1; check "no se puede regar con alerta" "$(estado WS_01)" FUERA_DE_SERVICIO
web "idWS=WS_01&accion=ACTIVAR" estado >/dev/null; sleep 1; check "activar a mano no salta la alerta" "$(estado WS_01)" FUERA_DE_SERVICIO
check "PUT repetido no cambia nada" "$(alerta PUT WS_01)" 200
check "DELETE alerta" "$(alerta DELETE WS_01)" 200; sleep 1; check "WS_01 vuelve a disponible" "$(estado WS_01)" DISPONIBLE

echo "== #23.2 Alerta durante un riego: el riego termina y después pasa a FS (CLIMA)"
T=$(date -u +%FT%TZ); web "idWS=WS_01&accion=START&duracion=7" riego >/dev/null; sleep 2
check "PUT alerta" "$(alerta PUT WS_01)" 200; sleep 1
check "sigue regando" "$(estado WS_01)" REGANDO; check "parada pendiente" "$(campo WS_01 pendienteParada)" true
check "no se ha mandado parar" "$(cuenta $T 'Enviado PARAR_RIEGO#WS_01 ')" 0
sleep 7; check "al acabar: fuera de servicio" "$(estado WS_01)" FUERA_DE_SERVICIO; check "motivo CLIMA" "$(campo WS_01 motivo)" CLIMA
check "DELETE alerta" "$(alerta DELETE WS_01)" 200; sleep 1; check "WS_01 vuelve a disponible" "$(estado WS_01)" DISPONIBLE

echo "== #23.3 Alerta que se cancela antes de acabar el riego: no pasa nada"
web "idWS=WS_01&accion=START&duracion=6" riego >/dev/null; sleep 2
alerta PUT WS_01 >/dev/null; sleep 1; alerta DELETE WS_01 >/dev/null
check "parada pendiente anulada" "$(campo WS_01 pendienteParada)" false
sleep 6; check "acaba disponible" "$(estado WS_01)" DISPONIBLE

echo "== #23.4 Una WS bloqueada a mano NO se reactiva al cancelar la alerta"
web "idWS=WS_02&accion=BLOQUEAR" estado >/dev/null; sleep 1; check "bloqueada a mano" "$(campo WS_02 motivo)" CENTRAL
check "PUT alerta" "$(alerta PUT WS_02)" 200; check "el motivo sigue siendo CENTRAL" "$(campo WS_02 motivo)" CENTRAL
check "DELETE alerta" "$(alerta DELETE WS_02)" 200; sleep 1
check "sigue fuera de servicio" "$(estado WS_02)" FUERA_DE_SERVICIO; check "motivo CENTRAL" "$(campo WS_02 motivo)" CENTRAL
alerta PUT WS_02 >/dev/null; web "idWS=WS_02&accion=ACTIVAR" estado >/dev/null; sleep 1
check "activar con alerta: sigue fuera, ahora por CLIMA" "$(campo WS_02 motivo)" CLIMA
alerta DELETE WS_02 >/dev/null; sleep 1; check "fin de alerta: disponible" "$(estado WS_02)" DISPONIBLE

echo "== #23.5 La alerta sobrevive a un reinicio del Monitor, y errores de la API"
alerta PUT WS_02 >/dev/null; docker compose restart ws02_monitor >/dev/null 2>&1; sleep 8
check "tras reconectar sigue fuera por CLIMA" "$(campo WS_02 motivo)" CLIMA
alerta DELETE WS_02 >/dev/null; espera_estado WS_02 DISPONIBLE 10; check "WS_02 disponible" "$(estado WS_02)" DISPONIBLE
check "alerta de una WS que no existe" "$(alerta PUT WS_99)" 404
check "sin id" "$(alerta PUT '')" 400
check "método no permitido" "$(alerta GET WS_01)" 405

echo "== #8 Bloquear a mano durante un riego: corta ya (no espera)"
web "idWS=WS_01&accion=START&duracion=30" riego >/dev/null; sleep 2
web "idWS=WS_01&accion=BLOQUEAR" estado >/dev/null; sleep 1
check "fuera de servicio al momento" "$(estado WS_01)" FUERA_DE_SERVICIO; check "motivo CENTRAL" "$(campo WS_01 motivo)" CENTRAL
web "idWS=WS_01&accion=ACTIVAR" estado >/dev/null; sleep 1; check "WS_01 disponible" "$(estado WS_01)" DISPONIBLE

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
docker compose stop central >/dev/null 2>&1
check "#22 el Front sigue en pie" "$(curl -s -o /dev/null -w '%{http_code}' localhost:3000/)" 200
check "#22 el Front avisa con 502" "$(curl -s -o /dev/null -w '%{http_code}' localhost:3000/api/estaciones)" 502
docker compose start central >/dev/null 2>&1; sleep 15
check "#22 el Front se recupera solo" "$(curl -s -o /dev/null -w '%{http_code}' localhost:3000/api/estaciones)" 200
check "WS_01 reconectada" "$(estado WS_01)" DISPONIBLE; check "WS_02 reconectada" "$(estado WS_02)" DISPONIBLE

echo; echo "RESULTADO: $OK OK, $KO fallos"
