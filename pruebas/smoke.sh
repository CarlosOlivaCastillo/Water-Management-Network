#!/usr/bin/env bash
# Batería de pruebas #12 y #15 (Registry HTTPS + menú del Monitor), #22 (Front), #23 (clima), #19 y #20 (cifrado y revocación),
# #26-#28 (auditoría), tareas B de la rúbrica (token con caducidad, Registry autenticado, errores visibles,
# clave cambiada en un extremo, interruptor de API, Kafka caído), #29 (despliegue), #4, #5, #6 y resiliencia R1.
# Necesita curl, python3 y los certificados (bash certs/generar.sh).
# Uso (desde la raíz del repo, con el sistema levantado):
#   docker compose up -d --build broker central registry front ws01_monitor ws01_engine ws02_monitor ws02_engine && docker compose build fo
#   bash pruebas/smoke.sh
OK=0; KO=0
estado() { curl -s localhost:8081/api/estaciones | grep -o "\"idWS\":\"$1\",\"estado\":\"[A-Z_]*\"" | sed 's/.*estado":"//;s/"//'; }
cuenta() { docker compose logs --since "$1" central 2>/dev/null | grep -c -- "$2"; }
check() { if [ "$2" = "$3" ]; then echo "  [OK] $1 ($2)"; OK=$((OK+1)); else echo "  [FALLO] $1: esperado '$3', obtenido '$2'"; KO=$((KO+1)); fi; }
web() { curl -s -X POST -d "$1" localhost:3000/api/$2; echo; }   # las órdenes del panel pasan por el Front (#22)
espera_estado() { for i in $(seq 1 $3); do [ "$(estado $1)" = "$2" ] && return; sleep 1; done; }
REG=https://localhost:8090/registry/ws
codigo() { curl -s -m 5 --cacert certs/wm-cert.pem -o /dev/null -w '%{http_code}' "$@"; }   # 000 = no hubo conexión
menu() { python3 "$(dirname "$0")/tecla.py" "$1" "$2"; }   # escribe una opción en el menú de un Monitor
campo() { curl -s localhost:8081/api/estaciones | grep -o "{\"idWS\":\"$1\"[^}]*}" | grep -o "\"$2\":[^,}]*" | sed 's/.*://;s/"//g'; }   # campo WS_01 motivo
alerta() { curl -s -o /dev/null -w '%{http_code}' -X "$1" localhost:8081/api/alertas/$2; }   # alerta PUT|DELETE WS_01 (lo que hará WM_W)
sock() { python3 "$(dirname "$0")/socket_central.py" "$@" 2>&1; }   # habla con el socket TLS de Central
kprod() { docker exec -i broker /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server broker:29092 --topic "$1" --property parse.key=true --property key.separator=: >/dev/null 2>&1; }
kcons() { docker exec broker /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:29092 --topic "$1" --from-beginning --timeout-ms 6000 --property print.key=true 2>/dev/null | grep $'\t'; }   # solo mensajes (clave<TAB>valor), sin avisos de la herramienta
logs() { docker compose logs --since "$1" "$2" 2>/dev/null | grep -c -- "$3"; }
auditoria() { curl -s 'localhost:8081/api/auditoria?limit=1000'; }
KEY=${REGISTRY_API_KEY:-wm-alta-dev}                                 # clave de alta del Registry (B4)
tok() { docker exec "$1" cat /cred/cred_$2.txt; }                       # token de una WS: tok ws01_monitor WS_01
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

echo "== #12 Registry: API REST (con la autenticación de B4)"
T1=$(tok ws01_monitor WS_01)
check "alta duplicada" "$(codigo -X POST $REG -H "X-Api-Key: $KEY" -d '{"idWS":"WS_01","ciudad":"Alicante"}')" 409
check "alta sin ciudad" "$(codigo -X POST $REG -H "X-Api-Key: $KEY" -d '{"idWS":"WS_X"}')" 400
check "ubicación con '#' (separador del protocolo)" "$(codigo -X PUT $REG/WS_01 -H "Authorization: Bearer $T1" -d '{"ubicacion":"a#b"}')" 400
check "alta id no válido" "$(codigo -X POST $REG -H "X-Api-Key: $KEY" -d '{"idWS":"WS 1","ciudad":"Alicante"}')" 400
check "GET existente" "$(codigo $REG/WS_01)" 200
check "GET no enseña el hash ni el token" "$(curl -s --cacert certs/wm-cert.pem $REG/WS_01 | grep -c -e cred -e token)" 0
check "GET inexistente" "$(codigo $REG/WS_99)" 404
check "PUT ubicación" "$(codigo -X PUT $REG/WS_01 -H "Authorization: Bearer $T1" -d '{"ubicacion":"Parque Central - Norte"}')" 200
check "PUT vacío" "$(codigo -X PUT $REG/WS_01 -H "Authorization: Bearer $T1" -d '{}')" 400
check "PUT inexistente" "$(codigo -X PUT $REG/WS_99 -H "Authorization: Bearer $T1" -d '{"ciudad":"Elche"}')" 404
check "método no permitido" "$(codigo -X PATCH $REG/WS_01)" 405
B=$(curl -s --cacert certs/wm-cert.pem -X POST $REG -H "X-Api-Key: $KEY" -d '{"idWS":"WS_TMP","ciudad":"Alicante"}')
check "alta temporal" "$(echo "$B" | grep -c '"token"')" 1
check "el alta devuelve la caducidad" "$(echo "$B" | grep -c '"expira":[0-9]')" 1
TT=$(echo "$B" | sed 's/.*"token":"\([^"]*\)".*/\1/')
check "DELETE" "$(codigo -X DELETE $REG/WS_TMP -H "Authorization: Bearer $TT")" 204
check "DELETE repetido" "$(codigo -X DELETE $REG/WS_TMP -H "Authorization: Bearer $TT")" 404

echo "== B4 API del Registry autenticada (solo quien se autentica)"
check "alta sin X-Api-Key" "$(codigo -X POST $REG -d '{"idWS":"WS_Y","ciudad":"Elche"}')" 401
check "alta con X-Api-Key mala" "$(codigo -X POST $REG -H 'X-Api-Key: mala' -d '{"idWS":"WS_Y","ciudad":"Elche"}')" 401
check "PUT sin token" "$(codigo -X PUT $REG/WS_01 -d '{"ubicacion":"x"}')" 401
check "PUT con token de otra WS" "$(codigo -X PUT $REG/WS_01 -H "Authorization: Bearer $(tok ws02_monitor WS_02)" -d '{"ubicacion":"x"}')" 403
check "DELETE sin token" "$(codigo -X DELETE $REG/WS_01)" 401
check "DELETE con token de otra WS" "$(codigo -X DELETE $REG/WS_01 -H "Authorization: Bearer $(tok ws02_monitor WS_02)")" 403
check "WS_01 sigue registrada" "$(codigo $REG/WS_01)" 200
check "renovar sin token" "$(codigo -X POST $REG/WS_01/token)" 401
check "auditoría: el Registry registra los intentos fallidos" "$(auditoria | grep -c 'REGISTRY')" 1

echo "== #22 Front en Node: sirve el panel y consume API_Central"
check "panel" "$(curl -s -o /dev/null -w '%{http_code}' localhost:3000/)" 200
check "el panel es el HTML" "$(curl -s localhost:3000/ | grep -c '<title>Water Management Network')" 1
check "/api por el Front = API_Central" "$(curl -s localhost:3000/api/estaciones | grep -o '"idWS":"[A-Z_0-9]*"' | sort | tr -d '\n')" "$(curl -s localhost:8081/api/estaciones | grep -o '"idWS":"[A-Z_0-9]*"' | sort | tr -d '\n')"

echo "== Estado inicial"; check "WS_01 disponible" "$(estado WS_01)" DISPONIBLE; check "WS_02 disponible" "$(estado WS_02)" DISPONIBLE

echo "== #4.1 Riego web de 6 s: Central lo inicia y lo para con su temporizador"
T=$(date -u +%FT%TZ); web "idWS=WS_01&accion=START&duracion=6" riego >/dev/null; sleep 2
check "WS_01 regando" "$(estado WS_01)" REGANDO
check "#12 no se puede dar de baja regando" "$(codigo -X DELETE $REG/WS_01 -H "Authorization: Bearer $(tok ws01_monitor WS_01)")" 409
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

echo "== #20 Socket TLS de Central: sin AUTH no se acepta nada"
check "REGISTRO sin token (R1) rechazado" "$(sock 'REGISTRO#WS_01#x')" "<NACK>#AUTH_REQUERIDA"
check "FUGA sin autenticar rechazada" "$(sock 'FUGA#WS_01')" "<NACK>#AUTH_REQUERIDA"
check "AUTH con token falso" "$(sock 'AUTH#WS_01#tokenFalso')" "<NACK>#CRED_INVALIDA"
check "AUTH de una WS no registrada" "$(sock 'AUTH#WS_77#x')" "<NACK>#NO_REGISTRADA"
check "WS_01 no se ha visto afectada" "$(estado WS_01)" DISPONIBLE
TOK=$(docker exec ws01_monitor cat /cred/cred_WS_01.txt)
R=$(sock "AUTH#WS_01#$TOK" "PING#WS_01" "BLOQUEAR#WS_02")
check "AUTH correcto devuelve clave" "$(echo "$R" | sed -n 1p | cut -c1-6)" "<ACK>#"
check "tras AUTH, mensaje en claro rechazado" "$(echo "$R" | sed -n 2p)" "<NACK>"
check "tras AUTH, BLOQUEAR en claro rechazado" "$(echo "$R" | sed -n 3p)" "<NACK>"
check "WS_02 no se ha bloqueado" "$(estado WS_02)" DISPONIBLE
espera_estado WS_01 DISPONIBLE 15; check "el Monitor de WS_01 re-autentica solo" "$(estado WS_01)" DISPONIBLE

echo "== #19 Kafka cifrado entre Central y Engine (clave Kafka = idWS en claro)"
web "idWS=WS_01&accion=START&duracion=4" riego >/dev/null; sleep 6
O=$(kcons ordenes-riego); Tm=$(kcons telemetria-estaciones)
check "hay órdenes en el topic" "$([ "$(echo "$O" | grep -c .)" -gt 0 ] && echo si)" si
check "ninguna orden en claro" "$(echo "$O" | grep -v $'\tENC#' | grep -c .)" 0
check "clave Kafka de las órdenes = idWS" "$(echo "$O" | grep -c $'^WS_0[12]\tENC#')" "$(echo "$O" | grep -c .)"
check "hay telemetría en el topic" "$([ "$(echo "$Tm" | grep -c .)" -gt 0 ] && echo si)" si
check "ninguna telemetría en claro" "$(echo "$Tm" | grep -v $'\tENC#' | grep -c .)" 0
T=$(date -u +%FT%TZ); echo 'WS_01:INICIAR_RIEGO#WS_01#5' | kprod ordenes-riego; sleep 3
check "Engine rechaza una orden en claro" "$(logs $T ws01_engine 'Mensaje rechazado: la orden llegó en claro')" 1
check "no abre la válvula" "$(logs $T ws01_engine 'Electroválvula ABIERTA')" 0
echo 'WS_01:ENC#AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA' | kprod ordenes-riego; sleep 3
check "Engine rechaza una orden con otra clave" "$(logs $T ws01_engine 'no se puede descifrar')" 1
echo 'WS_01:TELEMETRIA#WS_01#99.00#9999.00#1' | kprod telemetria-estaciones; sleep 3
check "Central descarta telemetría en claro" "$(logs $T central 'en .telemetria-estaciones. DESCARTADO: llegó en claro')" 1
check "el volumen de WS_01 no se ha falseado" "$(curl -s localhost:8081/api/estaciones | grep -c '"volumen":9999')" 0
echo 'WS_02:START_RIEGO#WS_02#CENTRAL#0' | kprod peticiones_riego; sleep 3
check "Central descarta petición de WS en claro" "$(logs $T central 'en .peticiones_riego. DESCARTADO: llegó en claro')" 1
check "WS_02 no riega" "$(estado WS_02)" DISPONIBLE

echo "== B1 Mensajes ininteligibles visibles en Central y en el Front"
check "Central avisa: mensajes ininteligibles de WS_01" "$([ "$(logs $T central 'No se puede comunicar con WS WS_01: mensajes ininteligibles')" -ge 1 ] && echo si)" si
check "un solo aviso por racha (WS_02)" "$(logs $T central 'No se puede comunicar con WS WS_02: mensajes ininteligibles')" 1
check "errorCifrado en /api/estaciones" "$(campo WS_02 errorCifrado)" true
check "evento visible en el panel (/api/logs)" "$([ "$(curl -s localhost:3000/api/logs | grep -o 'mensajes ininteligibles' | wc -l)" -ge 1 ] && echo si)" si
T2=$(date -u +%FT%TZ); for i in 1 2 3; do echo 'WS_01:TELEMETRIA#WS_01#1#1#1' | kprod telemetria-estaciones; done; sleep 3
check "antirrebote: 3 mensajes seguidos dan como mucho un aviso" "$([ "$(logs $T2 central 'No se puede comunicar con WS WS_01')" -le 1 ] && echo si)" si

echo "== #20 Revocación de la clave de WS_02 (D7)"
T=$(date -u +%FT%TZ)
check "API: revocar" "$(curl -s -X POST localhost:3000/api/estado -d 'idWS=WS_02&accion=REVOCAR' | grep -c '"success":true')" 1
sleep 1; check "fuera de servicio" "$(estado WS_02)" FUERA_DE_SERVICIO; check "motivo REVOCADA" "$(campo WS_02 motivo)" REVOCADA
check "ya no tiene clave" "$(campo WS_02 tieneClave)" false
sleep 5
check "el Monitor recibe REAUTH" "$(logs $T ws02_monitor 'REVOCADO la clave')" 1
check "el Engine recibe KEY_REVOKED" "$(logs $T ws02_engine 'Clave REVOCADA')" 1
web "idWS=WS_02&accion=ACTIVAR" estado >/dev/null; sleep 1
check "activar a mano no la reactiva" "$(campo WS_02 motivo)" REVOCADA
web "idWS=WS_02&accion=START&duracion=5" riego >/dev/null; sleep 1; check "no se puede regar" "$(estado WS_02)" FUERA_DE_SERVICIO
check "sigue revocada pasados 5 s (no se re-autentica sola)" "$(campo WS_02 motivo)" REVOCADA
menu ws02_monitor 3; espera_estado WS_02 DISPONIBLE 15
check "re-autenticar desde el menú: disponible" "$(estado WS_02)" DISPONIBLE
check "con clave nueva" "$(campo WS_02 tieneClave)" true
sleep 2; check "el Engine recibe la clave nueva" "$([ "$(logs $T ws02_engine 'Clave AES recibida')" -ge 1 ] && echo si)" si
web "idWS=WS_02&accion=START&duracion=3" riego >/dev/null; sleep 2; check "riega con la clave nueva" "$(estado WS_02)" REGANDO
sleep 4; check "y termina" "$(estado WS_02)" DISPONIBLE
check "el AUTH nuevo limpia errorCifrado" "$(campo WS_02 errorCifrado)" false

echo "== #20 Bloqueo y revocación no se pisan; una WS revocada no vuelve sola"
T=$(date -u +%FT%TZ)
web "idWS=WS_02&accion=BLOQUEAR" estado >/dev/null
curl -s -X POST localhost:3000/api/estado -d 'idWS=WS_02&accion=REVOCAR' >/dev/null; sleep 1
check "bloqueada y revocada: manda el bloqueo" "$(campo WS_02 motivo)" CENTRAL
docker compose restart ws02_monitor >/dev/null 2>&1; sleep 10
check "reiniciar el Monitor no le da clave" "$(campo WS_02 tieneClave)" false
check "Central rechaza el AUTH automático (REVOCADA)" "$([ "$(logs $T central 'AUTH_FAIL.*REVOCADA')" -ge 1 ] && echo si)" si
web "idWS=WS_02&accion=ACTIVAR" estado >/dev/null; sleep 1
check "activar quita el bloqueo pero sigue sin clave" "$(campo WS_02 tieneClave)" false
check "y no está disponible (sin Monitor autenticado: desconectada)" "$(estado WS_02)" DESCONECTADA
menu ws02_monitor 3; espera_estado WS_02 DISPONIBLE 15
check "solo la opción 3 la devuelve a disponible" "$(estado WS_02)" DISPONIBLE

echo "== Un bloqueo a mano sobrevive a la reconexión del Monitor"
web "idWS=WS_02&accion=BLOQUEAR" estado >/dev/null; docker compose restart ws02_monitor >/dev/null 2>&1; sleep 10
check "tras reconectar sigue bloqueada (CENTRAL)" "$(campo WS_02 motivo)" CENTRAL
web "idWS=WS_02&accion=ACTIVAR" estado >/dev/null; espera_estado WS_02 DISPONIBLE 5; check "activar: disponible" "$(estado WS_02)" DISPONIBLE

echo "== B2 Clave cambiada solo en el Engine de WS_01: incidencia en Engine, Central y Front, y recuperación"
T=$(date -u +%FT%TZ)
web "idWS=WS_01&accion=START&duracion=2" riego >/dev/null; sleep 4   # orden buena: cierra la racha de #19
espera_estado WS_01 DISPONIBLE 10
T=$(date -u +%FT%TZ); menu ws01_engine 4; sleep 1
check "menú 4 del Engine: clave corrompida" "$(logs $T ws01_engine 'CORROMPIDA solo en el Engine')" 1
web "idWS=WS_01&accion=START&duracion=4" riego >/dev/null; sleep 6
check "el Engine no entiende la orden" "$([ "$(logs $T ws01_engine 'no se puede descifrar')" -ge 1 ] && echo si)" si
check "Engine: aviso de incidencia una sola vez" "$(logs $T ws01_engine 'Mensajes ininteligibles con WM_Central')" 1
check "con la clave corrupta no abre la válvula" "$(logs $T ws01_engine 'Electroválvula ABIERTA')" 0
espera_estado WS_01 DISPONIBLE 10
T=$(date -u +%FT%TZ); menu ws01_engine 5; sleep 1
check "menú 5 del Engine: clave restaurada" "$(logs $T ws01_engine 'RESTAURADA')" 1
web "idWS=WS_01&accion=START&duracion=3" riego >/dev/null; sleep 2
check "Engine: cifrado restablecido" "$(logs $T ws01_engine 'Comunicación cifrada con WM_Central restablecida')" 1
check "riega otra vez" "$(estado WS_01)" REGANDO
espera_estado WS_01 DISPONIBLE 10
T=$(date -u +%FT%TZ); menu ws01_engine 4; web "idWS=WS_01&accion=START&duracion=4" riego >/dev/null; sleep 2
check "Central y Front: incidencia de cifrado con WS_01" "$([ "$(logs $T central 'No se puede comunicar con WS WS_01: mensajes ininteligibles')" -ge 1 ] && echo si)$(campo WS_01 errorCifrado)" sitrue
espera_estado WS_01 DISPONIBLE 10
T=$(date -u +%FT%TZ); menu ws01_monitor 3; sleep 4
check "un KEY# nuevo sustituye a la clave corrompida" "$(logs $T ws01_engine 'sustituye a la clave corrompida')" 1
espera_estado WS_01 DISPONIBLE 10; check "WS_01 disponible tras re-autenticar" "$(estado WS_01)" DISPONIBLE

echo "== B11 (R1) Un FO para el riego de otro: el FIN_RIEGO va al dueño"
T=$(date -u +%FT%TZ)
echo 'FO_01:START_RIEGO#WS_02#FO_01#30' | kprod peticiones_riego; espera_estado WS_02 REGANDO 15
echo 'FO_02:STOP_RIEGO#WS_02#FO_02' | kprod peticiones_riego; espera_estado WS_02 DISPONIBLE 15
check "FIN_RIEGO al dueño (FO_01)" "$([ "$(logs $T central 'FO (FO_01)] Respuesta enviada: FIN_RIEGO#WS_02')" -ge 1 ] && echo si)" si
check "auditoría: quién pidió la parada" "$([ "$(auditoria | grep -o 'pedida por FO_02' | wc -l)" -ge 1 ] && echo si)" si

echo "== Riego denegado con el estado real, FO nuevos y hora local"
T=$(date -u +%FT%TZ)
web "idWS=WS_02&accion=BLOQUEAR" estado >/dev/null; espera_estado WS_02 FUERA_DE_SERVICIO 10
echo 'FO_01:START_RIEGO#WS_02#FO_01#5' | kprod peticiones_riego; sleep 4
check "Central: 'WS no disponible. WS fuera de servicio'" "$([ "$(logs $T central 'WS WS_02 no disponible. WS fuera de servicio (CENTRAL)')" -ge 1 ] && echo si)" si
check "el FO recibe el motivo real" "$([ "$(logs $T central 'Respuesta enviada: NACK#WS_02#WS WS_02 no disponible. WS fuera de servicio (CENTRAL)')" -ge 1 ] && echo si)" si
check "auditoría con el estado" "$([ "$(auditoria | grep -c 'rechazado: WS WS_02 no disponible. WS fuera de servicio')" -ge 1 ] && echo si)" si
web "idWS=WS_02&accion=ACTIVAR" estado >/dev/null; espera_estado WS_02 DISPONIBLE 10
echo 'PEPE:START_RIEGO#WS_02#PEPE#3' | kprod peticiones_riego; sleep 3
check "operario con id no válido rechazado" "$([ "$(logs $T central 'operario PEPE no válido')" -ge 1 ] && echo si)" si
echo 'FO_06:START_RIEGO#WS_02#FO_06#3' | kprod peticiones_riego; espera_estado WS_02 REGANDO 10
check "FO_06 (nuevo) puede regar" "$(estado WS_02)" REGANDO
check "FO_06 dado de alta como operario" "$(curl -s localhost:8081/api/operarios | grep -c '"FO_06"')" 1
check "/api/operarios sin WEB_PANEL ni CENTRAL" "$(curl -s localhost:8081/api/operarios | grep -c -e WEB_PANEL -e '"CENTRAL"')" 0
espera_estado WS_02 DISPONIBLE 15
check "hora de la auditoría = hora local (Europe/Madrid)" "$(auditoria | python3 -c '
import json,sys,datetime,zoneinfo
ts=json.load(sys.stdin)[0]["timestamp"]
t=datetime.datetime.strptime(ts,"%Y-%m-%d %H:%M:%S").replace(tzinfo=zoneinfo.ZoneInfo("Europe/Madrid"))
print("si" if abs((datetime.datetime.now(datetime.timezone.utc)-t).total_seconds())<120 else "no: "+ts)')" si

echo "== B3 Tokens con caducidad y renovación"
check "API: WS_01 tiene token" "$(campo WS_01 tieneToken)" true
check "API: tokenExpira es un instante" "$(campo WS_01 tokenExpira | grep -c '^[0-9]\{13\}$')" 1
check "/api/estaciones no enseña el token" "$(curl -s localhost:8081/api/estaciones | grep -c -i -e '"token"' -e cred_hash)" 0
check "el Monitor guarda la caducidad" "$(docker exec ws02_monitor sh -c 'test -s /cred/cred_WS_02_expira.txt && echo si || echo no')" si
T=$(date -u +%FT%TZ); VIEJO=$(tok ws02_monitor WS_02)
menu ws02_monitor 4; sleep 3
check "opción 4 del Monitor: token renovado" "$(logs $T ws02_monitor 'Token renovado (200)')" 1
check "el token viejo ya no vale en el Registry" "$(codigo -X PUT $REG/WS_02 -H "Authorization: Bearer $VIEJO" -d '{"ubicacion":"x"}')" 403
check "ni en Central" "$(sock "AUTH#WS_02#$VIEJO")" "<NACK>#CRED_INVALIDA"
check "WS_02 sigue disponible" "$(estado WS_02)" DISPONIBLE
check "auditoría: RENOVAR_TOKEN" "$(auditoria | grep -o '"accion":"RENOVAR_TOKEN"' | head -1 | grep -c .)" 1
# Token caducado: se fuerza la caducidad en la BD (cred_expira en el pasado) y se re-autentica
docker run --rm -v "$(docker volume ls -q | grep '_bd_central$' | head -1)":/datos eclipse-temurin:17-jdk-alpine sh -c 'apk add -q sqlite >/dev/null 2>&1; sqlite3 /datos/watermanagement.db "UPDATE estaciones SET cred_expira = 1000 WHERE idWS = '"'"'WS_02'"'"'"' >/dev/null 2>&1
T=$(date -u +%FT%TZ); TOK2=$(tok ws02_monitor WS_02)
check "AUTH con token caducado" "$(sock "AUTH#WS_02#$TOK2")" "<NACK>#TOKEN_CADUCADO"
menu ws02_monitor 3; sleep 6
check "el Monitor lo renueva solo" "$(logs $T ws02_monitor 'Token caducado: renovándolo')" 1
espera_estado WS_02 DISPONIBLE 15; check "y vuelve a estar disponible" "$(estado WS_02)" DISPONIBLE

echo "== B5 Riegos en curso y token en el panel"
web "idWS=WS_01&accion=START&duracion=20" riego >/dev/null; sleep 2
check "riego en /api/riegos (vía Front)" "$(curl -s localhost:3000/api/riegos | grep -c '"idWS":"WS_01"')" 1
check "tiempo restante calculado por Central" "$(curl -s localhost:3000/api/riegos | grep -o '"restante":[0-9]*' | head -1 | grep -c '"restante":1[0-9]')" 1
check "el panel tiene la sección de riegos en curso" "$([ "$(curl -s localhost:3000/ | grep -c -i 'riegos en curso')" -ge 1 ] && echo si)" si
web "idWS=WS_01&accion=STOP" riego >/dev/null; sleep 1

echo "== B1 Estado de OpenWeather (lo informa WM_W por API_Central)"
T=$(date -u +%FT%TZ)
check "PUT no disponible" "$(curl -s -o /dev/null -w '%{http_code}' -X PUT -d '{"disponible":false,"motivo":"prueba"}' localhost:8081/api/clima/estado)" 200
check "GET lo refleja (vía Front)" "$(curl -s localhost:3000/api/clima/estado | grep -c '"disponible":false')" 1
check "aviso en Central" "$(logs $T central 'No se puede acceder al clima: conexión con OpenWeather no disponible')" 1
curl -s -o /dev/null -X PUT -d '{"disponible":false,"motivo":"prueba"}' localhost:8081/api/clima/estado; sleep 1
check "un PUT repetido no repite el aviso" "$(logs $T central 'CENTRAL\] No se puede acceder al clima')" 1
check "PUT disponible" "$(curl -s -o /dev/null -w '%{http_code}' -X PUT -d '{"disponible":true}' localhost:8081/api/clima/estado)" 200
check "restablecido en Central" "$(logs $T central 'Conexión con OpenWeather restablecida')" 1
check "PUT sin 'disponible'" "$(curl -s -o /dev/null -w '%{http_code}' -X PUT -d '{}' localhost:8081/api/clima/estado)" 400
check "/api/clima sigue siendo la lista" "$(curl -s localhost:8081/api/clima | cut -c1)" "["

echo "== B6 API_Central se para y el riego sigue (opción 9 de la consola de Central)"
T=$(date -u +%FT%TZ)
web "idWS=WS_02&accion=START&duracion=6" riego >/dev/null; sleep 1
menu wm_central 9; sleep 2
check "API caída" "$(curl -s -m 3 -o /dev/null -w '%{http_code}' localhost:8081/api/estaciones)" 000
check "el Front avisa con 502" "$(curl -s -o /dev/null -w '%{http_code}' localhost:3000/api/estaciones)" 502
check "mensaje en Central" "$(logs $T central 'API_Central DETENIDA')" 1
sleep 7; check "el riego terminó con la API caída (PARAR enviado)" "$([ "$(logs $T central 'Enviado PARAR_RIEGO#WS_02 ')" -ge 1 ] && echo si)" si
menu wm_central 9; sleep 2
check "API restablecida" "$(curl -s -o /dev/null -w '%{http_code}' localhost:8081/api/estaciones)" 200
check "mensaje de restablecida" "$(logs $T central 'API_Central restablecida en :8081')" 1

echo "== #6 Reinicio del Monitor: el Engine se reconecta sin rearrancar"
T=$(date -u +%FT%TZ); docker compose restart ws01_monitor >/dev/null 2>&1; sleep 8
check "Engine reconectado como WS_01" "$(docker compose logs --since $T ws01_engine | grep -c 'Conectado al Monitor \[WS_01\]')" 1
check "no rearranca Kafka" "$(docker compose logs --since $T ws01_engine | grep -c 'Iniciando Engine')" 0
espera_estado WS_01 DISPONIBLE 10; check "WS_01 disponible" "$(estado WS_01)" DISPONIBLE

echo "== R1 Caída del Engine (Ctrl+C): FUGA y recuperación"
docker compose stop ws02_engine >/dev/null 2>&1; espera_estado WS_02 FUGA 10; check "WS_02 en FUGA" "$(estado WS_02)" FUGA
docker compose start ws02_engine >/dev/null 2>&1; espera_estado WS_02 DISPONIBLE 20; check "WS_02 recuperada" "$(estado WS_02)" DISPONIBLE

echo "== R1 Caída del Monitor"
docker compose stop ws01_monitor >/dev/null 2>&1; sleep 6; E=$(estado WS_01); echo "  [INFO] WS_01 con Monitor caído: $E"
docker compose start ws01_monitor >/dev/null 2>&1; espera_estado WS_01 DISPONIBLE 20; check "WS_01 recuperada" "$(estado WS_01)" DISPONIBLE

echo "== B1/B7 Registry caído y de vuelta (el riego no depende de él)"
docker compose stop registry >/dev/null 2>&1; T=$(date -u +%FT%TZ); menu ws02_monitor 4; sleep 7
check "Monitor: WM_Registry no responde" "$(logs $T ws02_monitor 'WM_Registry no responde')" 1
check "WS_02 sigue disponible sin Registry" "$(estado WS_02)" DISPONIBLE
web "idWS=WS_02&accion=START&duracion=3" riego >/dev/null; sleep 1; check "y riega sin Registry" "$(estado WS_02)" REGANDO
docker compose start registry >/dev/null 2>&1; sleep 8; menu ws02_monitor 4; sleep 3
check "Monitor: Registry disponible de nuevo" "$(logs $T ws02_monitor 'WM_Registry disponible de nuevo')" 1
espera_estado WS_02 DISPONIBLE 10

echo "== R1 Caída de Central"
T0=$(date -u +%FT%TZ)
docker compose stop central >/dev/null 2>&1
check "#22 el Front sigue en pie" "$(curl -s -o /dev/null -w '%{http_code}' localhost:3000/)" 200
check "#22 el Front avisa con 502" "$(curl -s -o /dev/null -w '%{http_code}' localhost:3000/api/estaciones)" 502
docker compose start central >/dev/null 2>&1; sleep 15
check "#22 el Front se recupera solo" "$(curl -s -o /dev/null -w '%{http_code}' localhost:3000/api/estaciones)" 200
check "WS_01 reconectada" "$(estado WS_01)" DISPONIBLE; check "WS_02 reconectada" "$(estado WS_02)" DISPONIBLE
check "Monitor: conexión con Central restablecida" "$([ "$(logs $T0 ws01_monitor 'Conexión con WM_Central restablecida')" -ge 1 ] && echo si)" si

echo "== B7 Kafka caído y restablecido: avisos en Central y en el Engine"
web "idWS=WS_01&accion=START&duracion=60" riego >/dev/null; sleep 2
T=$(date -u +%FT%TZ); docker compose stop broker >/dev/null 2>&1; sleep 15
check "Central: Kafka no disponible" "$(logs $T central 'Kafka no disponible')" 1
check "Engine: no se puede enviar a Kafka (una vez)" "$(logs $T ws01_engine 'No se puede enviar a Kafka')" 1
docker compose start broker >/dev/null 2>&1; sleep 25
check "Central: Kafka restablecido" "$(logs $T central 'Conexión con Kafka restablecida')" 1
check "Engine: Kafka restablecido" "$([ "$(logs $T ws01_engine 'restablecida')" -ge 1 ] && echo si)" si
web "idWS=WS_01&accion=STOP" riego >/dev/null; espera_estado WS_01 DISPONIBLE 20

echo "== #26-#28 Auditoría: todo lo anterior queda registrado"
espera_estado WS_01 DISPONIBLE 20; A=$(auditoria)
for acc in RENOVAR_TOKEN ALTA_WS BAJA_WS MODIFICAR_WS AUTH_OK AUTH_FAIL RIEGO_INI RIEGO_FIN BLOQUEO ACTIVAR ALERTA_CLIMA FIN_ALERTA REVOCAR MSG_NO_DESCIFRABLE FUGA FIN_FUGA; do
  check "auditoría: $acc" "$(echo "$A" | grep -o "\"accion\":\"$acc\"" | head -1 | grep -c .)" 1
done
check "IP del FO (cabecera Kafka) en RIEGO_INI" "$(echo "$A" | grep -o '"origen_ip":"10.9.9.9","accion":"RIEGO_INI"' | head -1 | grep -c .)" 1
check "IP real del navegador vía Front" "$(echo "$A" | grep -o '"origen_ip":"[^"]*(vía [^"]*)"' | head -1 | grep -c .)" 1
check "actor y resultado en cada fila" "$(echo "$A" | grep -o '"actor":null' | grep -c .)" 0
check "audit.log: líneas JSON" "$(docker exec wm_central sh -c 'tail -1 /datos/audit.log' | cut -c1-7)" '{"ts":"'
check "audit.log lo escriben Central y Registry" "$(docker exec wm_central sh -c 'grep -c ALTA_WS /datos/audit.log' | grep -c '^[1-9]')" 1

echo "== #29 Despliegue Cloud: compose, .env y scripts"
check "compose cloud válido con .env.example" "$(docker compose -f docker-compose.cloud.yml --env-file .env.example config -q >/dev/null 2>&1 && echo si || echo no)" si
CFG=$(docker compose -f docker-compose.cloud.yml --env-file .env.example config 2>/dev/null)
check "el registry recibe REGISTRY_API_KEY y KEYSTORE_PASS" "$(echo "$CFG" | sed -n '/^  registry:/,/^  [a-z_]*:$/p' | grep -c -e 'REGISTRY_API_KEY:' -e 'KEYSTORE_PASS:')" 2
check "Kafka con volumen persistente" "$(echo "$CFG" | grep -c 'target: /bitnami/kafka')" 1
check ".env ignorado por git" "$(git check-ignore -q .env && echo si || echo no)" si
check "ec2_desplegar.sh sin errores de sintaxis" "$(bash -n deploy/ec2_desplegar.sh && echo si || echo no)" si
check "comprobar_cloud.sh contra el sistema local" "$(bash deploy/comprobar_cloud.sh 127.0.0.1 >/dev/null 2>&1; echo $?)" 0

echo; echo "RESULTADO: $OK OK, $KO fallos"
