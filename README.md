# 💧 Water Management Network — Sistemas Distribuidos (UA 2026/2027)

<img width="1114" height="1141" alt="Arquitectura Water Management Network" src="https://github.com/user-attachments/assets/e484ad25-503a-478c-8dbc-7f162f316fa6" />

Sistema distribuido para la supervisión y gestión centralizada del riego en parques y jardines de una ciudad. Combina **Sockets TCP síncronos con protocolo `<STX><DATA><ETX><LRC>`** (registro de estaciones, *heartbeat* cada 1s y alerta inmediata de fugas) con **mensajería asíncrona en Apache Kafka** (peticiones de operarios, órdenes a electroválvulas y *streaming* de telemetría de caudal/litros en tiempo real) y **persistencia SQLite** con **Cuadro de Mandos Web en tiempo real**.

* **Autores:** Carlos Oliva Castillo (`50384072L`) y Nael Alba (`48804733K`)
* **Parte Cloud:** AWS EC2, desplegada con `deploy/ec2_desplegar.sh` (Kafka + WM_Central/API_Central + WM_Registry + Front + SQLite). Alternativa en Railway en `deploy/railway/`.
* **Documentación de Entrega:**
  * 📄 [Memoria de la Release 2 (`docs/Memoria Práctica 2.docx`)](docs/Memoria%20Pr%C3%A1ctica%202.docx) · capturas en [`docs/capturas/`](docs/capturas/)
  * 🤖 [Registro de Prompts de IA (`prompts/PROMPTS_IA.md`)](prompts/PROMPTS_IA.md)

---

## 🧱 Estructura del código y compilación

| Carpeta | Contenido |
| :--- | :--- |
| `WM_Central/` | `WM_Central`, `GestorCentral`, `HiloServidor`, `ApiCentral` (API JSON, sin HTML) + `Dockerfile` |
| `WM_WS/` | `WM_WS_M` (Monitor), `WM_WS_E` (Engine) + `Dockerfile.monitor` y `Dockerfile.engine` |
| `WM_FO/` | `WM_FO` + `Dockerfile` |
| `Front/` | Panel web en Node.js + Express (`server.js`, `public/index.html`) + `Dockerfile` |
| `WM_Registry/` | `WM_Registry` (API REST por HTTPS de alta/baja de estaciones) + `Dockerfile` |
| `WM_W/` | `WM_W` (Weather Control Office: OpenWeather -> alertas a API_Central) + `ciudades.txt` + `Dockerfile` |
| `common/` | Clases compartidas (`ProtocoloUtil`, `RedUtil`, `CredencialUtil`, `TlsUtil`, `CryptoUtil`, `AuditLog`) |
| `certs/` | `generar.sh` / `generar.ps1`: crean el certificado autofirmado (los `.p12` y `.pem` no se suben a GitHub) |
| `pruebas/` | `smoke.sh`: batería automática de pruebas |
| `lib/` | Librerías de terceros (Kafka, SLF4J, SQLite JDBC) |
| `deploy/` | `ec2_desplegar.sh` (despliegue en AWS), `comprobar_cloud.sh` / `.ps1` (comprobación desde fuera), `railway/` |
| `docs/` | Memoria de la R2 (`Memoria Práctica 2.docx`), capturas y `protocolo.md` |
| `prompts/` | `PROMPTS_IA.md`: prompts de IA de cada integrante |

* **Compilar (JDK 17):** `./build.sh` en Linux o `.\build.ps1` en Windows. Genera `out/central`, `out/ws`, `out/fo` y `out/registry`.
* **Docker:** cada `Dockerfile` se construye **desde la raíz** del repo, p. ej. `docker build -f WM_Central/Dockerfile -t wm-central .`

---

## 🗺️ Mapa Rápido de Puertos e IPs

Cuando despliegues el sistema en **3 ordenadores distintos** (o **AWS Cloud + 2 ordenadores de laboratorio**), **solo necesitas saber UNA IP**: la **IP del Ordenador 1 (o de AWS)** donde corren `WM_Central` y `Apache Kafka`.

| Componente | Dónde se ejecuta | Puertos que escucha | A qué IP se conecta |
| :--- | :--- | :--- | :--- |
| **`WM_Central` + `SQLite` + `Kafka`** | **Ordenador 1** *(o instancia AWS EC2)* | **`8080`** (Sockets TCP)<br>**`8081`** (API_Central, JSON)<br>**`3000`** (Panel web: Front en Node)<br>**`9092`** (Broker Kafka) | Escucha conexiones entrantes (`0.0.0.0`). Anuncia su propia IP (`<IP_CENTRAL>`) en Kafka. |
| **`WM_Registry`** *(API REST de estaciones)* | **Ordenador 1** *(junto a Central: comparten la BD)* | **`8090`** (HTTPS REST) | Solo recibe peticiones. Usa el mismo fichero SQLite que Central (volumen `/datos`). |
| **Estaciones (`WM_WS_M` + `WM_WS_E`)** | **Ordenador 2** *(PC Lab Estaciones)* | `5001` (`WS_01`), `5002` (`WS_02`)... *(comunicación interna M <-> E)* | Se conecta a **`<IP_CENTRAL>:8080`** (socket TLS), **`:8090`** (Registry HTTPS) y **`:9092`** (Kafka, cifrado AES). |
| **`WM_W`** *(clima)* | **Ordenador de Operarios** | Ninguno | Consulta OpenWeather y llama a **`<IP_CENTRAL>:8081/api/alertas`**. Necesita `OPENWEATHER_API_KEY` (no va en el repo). |
| **Operarios (`WM_FO 1` y `WM_FO 2`)** | **Ordenador 3** *(PC Lab Operarios)* | Ninguno *(cliente Kafka)* | Se conecta a **`<IP_CENTRAL>:9092`** (Kafka). |

---

## 🚀 ESCENARIO 1: Parte Cloud en AWS + 2 ordenadores en el laboratorio

Despliegue de la R2: la parte Cloud llega ya desplegada en AWS EC2 y en el laboratorio solo se lanzan las estaciones y los operarios, **todo con Docker** (no hace falta JDK ni IDE).

---

### ☁️ PARTE CLOUD: AWS EC2 (Kafka + Central/API + Registry + Front + SQLite)

**1. Instancia (AWS Academy, `us-east-1`):** Ubuntu 24.04, `t3.small` o mayor, par de claves `vockey` (`labsuser.pem`). Security Group con entrada TCP **22, 8080, 8081, 8090, 3000 y 9092**. Recomendado: asociar una **Elastic IP** (si no, la IP cambia al parar el laboratorio).

**2. Desplegar** (dentro de la instancia):
```bash
ssh -i labsuser.pem ubuntu@<IP_AWS>
git clone https://github.com/CarlosOlivaCastillo/Water-Management-Network.git && cd Water-Management-Network && git checkout develop
./deploy/ec2_desplegar.sh                 # detecta la IP pública
```
El script instala Docker si falta, crea 2 GB de swap, genera el `.env` con **claves aleatorias** (`KEYSTORE_PASS`, `TRUSTSTORE_PASS`, `REGISTRY_API_KEY`; el `.env` no se sube a GitHub), crea los certificados con la IP pública, levanta `docker-compose.cloud.yml`, comprueba Kafka, la API, el Front y el Registry e **imprime lo que hay que llevar a los PCs del laboratorio**. Se puede repetir sin problema.

**3. Copiar a los PCs del laboratorio** (por `scp`, nunca por GitHub) y apuntar `REGISTRY_API_KEY` y `TRUSTSTORE_PASS` (salen en el resumen del script o en el `.env` de la instancia):
```powershell
scp -i labsuser.pem ubuntu@<IP_AWS>:Water-Management-Network/certs/wm-truststore.p12 certs\
scp -i labsuser.pem ubuntu@<IP_AWS>:Water-Management-Network/certs/wm-cert.pem certs\
```

**4. Comprobar desde cualquier PC:**
```powershell
powershell -ExecutionPolicy Bypass -File .\deploy\comprobar_cloud.ps1 <IP_AWS> -Kafka     # Windows
bash deploy/comprobar_cloud.sh <IP_AWS> --kafka                                          # Linux
```
Panel web: **`http://<IP_AWS>:3000`**.

**Si cambia la IP** (sin Elastic IP): `./deploy/ec2_desplegar.sh --solo-ip` en la instancia, volver a copiar `wm-truststore.p12` y `wm-cert.pem` y cambiar la IP en las variables de los PCs. Las claves no cambian.

**Logs y resiliencia** (en la instancia):
```bash
sudo docker compose -f docker-compose.cloud.yml logs -f central      # o broker, registry, front
sudo docker attach wm_central                                         # consola de Central (8 revocar, 9 parar/arrancar API_Central). Salir: Ctrl+P, Ctrl+Q
sudo docker compose -f docker-compose.cloud.yml stop registry         # y start registry: las WS autenticadas siguen regando
```

*Alternativa sin AWS:* la parte Cloud puede correr en un PC del laboratorio con `cp .env.example .env` (rellenar `IP_PUBLICA_CLOUD` con la IP de ese PC y las claves), `bash certs/generar.sh <IP>` y `docker compose -f docker-compose.cloud.yml --env-file .env up -d --build`.

---

### 🌱 ORDENADOR DE ESTACIONES: `WS_01` y `WS_02` (Monitor + Engine)

Con `certs/wm-truststore.p12` copiado desde la instancia, en PowerShell desde la carpeta del proyecto:
```powershell
$env:IP_CENTRAL="<IP_AWS>"; $env:IP_REGISTRY="<IP_AWS>"; $env:IP_KAFKA="<IP_AWS>"
$env:REGISTRY_API_KEY="<la del .env de la instancia>"; $env:TRUSTSTORE_PASS="<la del .env de la instancia>"
$env:IP_LOCAL="<IP de este PC>"          # para que la auditoría vea la IP real
docker compose -f docker-compose.lab-ws.yml up -d --build
docker attach ws01_monitor               # 1 = Alta en Registry, 3 = Autenticar (salir sin pararlo: Ctrl+P, Ctrl+Q)
docker attach ws01_engine                # ENTER = simular / resolver fuga · 4 = clave corrupta · 5 = restaurar clave
```

**Añadir una estación en caliente** (mismas imágenes; cambian el ID y el puerto Monitor ↔ Engine):
```powershell
docker run -dit --name ws03_monitor --network <proyecto>_default -v "${PWD}/certs/wm-truststore.p12:/certs/wm-truststore.p12:ro" -e ID_WS=WS_03 -e PUERTO_ENGINE=5003 -e UBICACION="Jardin Botanico" -e CIUDAD=Alicante -e IP_CENTRAL -e IP_REGISTRY -e REGISTRY_API_KEY -e TRUSTSTORE_PASS wm-monitor:latest
docker run -dit --name ws03_engine --network <proyecto>_default -e IP_MONITOR=ws03_monitor -e PUERTO_MONITOR=5003 -e IP_KAFKA -e PUERTO_KAFKA=9092 -e IP_LOCAL wm-engine:latest
```
(`<proyecto>` es el nombre de la carpeta del repo en minúsculas; se ve con `docker network ls`.)

*Alternativa con Java (JDK 17, R1):* `1_LAB_ESTACIONES.ps1` o, a mano, `java -cp "out/ws;lib/*" WM_WS_M 5001 <IP_AWS> 8080 WS_01` y `java -cp "out/ws;lib/*" WM_WS_E <IP_AWS> 9092 localhost 5001` (en Linux `:` en vez de `;`), con las mismas variables `REGISTRY_API_KEY` y `TRUSTSTORE_PASS` definidas.

---

### 👷 ORDENADOR DE OPERARIOS: `FO_01`, `FO_02` y `WM_W` (clima)

```powershell
$env:IP_KAFKA="<IP_AWS>"; $env:API_CENTRAL_URL="http://<IP_AWS>:8081"
$env:OPENWEATHER_API_KEY="<vuestra API key>"; $env:IP_LOCAL="<IP de este PC>"
docker compose -f docker-compose.lab-fo.yml up -d --build
docker attach wm_fo_01                   # AYUDA · LISTAR · WS_01#10 · STOP#WS_01 · FILE#tareas.txt
docker attach wm_w                       # menú de WM_W: cambiar la ciudad de una estación en caliente
docker compose -f docker-compose.lab-fo.yml run --rm -e ID_FO=FO_06 fo_01    # un operario nuevo (cualquier FO_n)
```
*Alternativa con Java:* `2_LAB_OPERARIOS.ps1` o `java -cp "out/fo;lib/*" WM_FO <IP_AWS> 9092 FO_01`.

---

## 💻 ESCENARIO 2: Probar Todo en 1 Solo Ordenador (`localhost`)

Si quieres levantar toda la red en tu propio portátil sin depender de otros PCs ni de AWS:

1. **Todo en Docker con las 7 estaciones municipales (`WS_01` a `WS_07`)**:
   ```powershell
   docker compose up -d --build
   ```
   Antes, **una sola vez**, genera los certificados: `bash certs/generar.sh` (o `.\certs\generar.ps1`).
   La BD empieza **vacía**. En este compose los monitores llevan `AUTO_ALTA: 1`: se dan de alta solos en el Registry (HTTPS), guardan su token y se autentican. En unos segundos el panel, **`http://localhost:3000`**, muestra las 7 estaciones en verde `DISPONIBLE`.
   Para hacerlo a mano (como en la defensa), quita `AUTO_ALTA` de una estación y usa su menú: `docker attach ws01_monitor` → `1` Alta, `3` Autenticar *(salir sin pararlo: `Ctrl+P`, `Ctrl+Q`)*.

---

## 📇 WM_Registry: API REST de estaciones (HTTPS `:8090`)

Una estación solo existe si se da de alta aquí. En el alta se genera su **token**: se muestra **una sola vez** y en la BD solo queda su hash SHA-256. El Registry **solo habla HTTPS**.

| Acción | Petición | Autenticación | Respuestas |
| :--- | :--- | :--- | :--- |
| Alta | `POST /registry/ws` `{"idWS","ubicacion","ciudad"}` | `X-Api-Key: <REGISTRY_API_KEY>` | `201` + `Location` + token y su caducidad · `400` · `401` · `409` ya existe |
| Consulta | `GET /registry/ws/{id}` | pública (no devuelve secretos) | `200` `{idWS,ubicacion,ciudad,estado}` · `404` |
| Modificar | `PUT /registry/ws/{id}` `{"ubicacion"?,"ciudad"?}` | `Authorization: Bearer <token de esa WS>` | `200` · `400` · `401` · `403` · `404` |
| Baja | `DELETE /registry/ws/{id}` | Bearer de esa WS o `X-Api-Key` | `204` · `401` · `403` · `404` · `409` si está regando |
| Renovar token | `POST /registry/ws/{id}/token` | Bearer (vale aunque esté caducado) | `200` + token nuevo · `401` · `403` |

El token **caduca** (`TOKEN_TTL_MIN`, por defecto 24 h). Si Central responde `<NACK>#TOKEN_CADUCADO`, el Monitor lo renueva solo y reintenta.

Lo normal es usarlo desde el **menú del Monitor**. A mano, con `curl` (`--cacert` = fíate solo de nuestro certificado):
```bash
curl -i --cacert certs/wm-cert.pem https://localhost:8090/registry/ws/WS_01
curl -i --cacert certs/wm-cert.pem -X POST https://localhost:8090/registry/ws -H "X-Api-Key: $REGISTRY_API_KEY" -d '{"idWS":"WS_08","ubicacion":"Parque Nuevo","ciudad":"Alicante"}'
curl -i --cacert certs/wm-cert.pem -X PUT https://localhost:8090/registry/ws/WS_08 -H "Authorization: Bearer <token>" -d '{"ciudad":"Elche"}'
curl -i --cacert certs/wm-cert.pem -X DELETE https://localhost:8090/registry/ws/WS_08 -H "Authorization: Bearer <token>"
```
*(En PowerShell usa `curl.exe`).* Sin Docker: `java -cp "out/registry;lib/*" WM_Registry 8090 watermanagement.db` (en Linux, `:` en vez de `;`), lanzado desde la raíz del repo, la misma carpeta que Central, para que compartan el `.db` y encuentre `certs/`.

## 🔐 Certificados HTTPS y menú del Monitor (R2)

**1. Generar el certificado (en el servidor, una vez):**
```bash
bash certs/generar.sh                 # solo localhost y Docker
bash certs/generar.sh <IP_SERVIDOR>   # laboratorio / AWS: la IP a la que se conectarán los Monitores
```
| Fichero | Qué es | Dónde va |
| :--- | :--- | :--- |
| `certs/wm-keystore.p12` | clave privada + certificado | **solo en el servidor** (Registry) |
| `certs/wm-truststore.p12` | solo el certificado | se **copia** a `certs/` en los PCs de las estaciones |
| `certs/wm-cert.pem` | el certificado en texto | para `curl --cacert` |

El Monitor **verifica** el certificado: si no es el nuestro, o no incluye la IP/nombre al que se conecta, rechaza la conexión. Por eso, si cambia la IP del servidor (AWS la cambia al reiniciar la instancia), hay que volver a generar y a copiar el truststore. Contraseñas: variables `KEYSTORE_PASS` / `TRUSTSTORE_PASS` (por defecto, una de desarrollo).

**2. Menú del Monitor:**
| Opción | Qué hace |
| :--- | :--- |
| `1` Alta | `POST` por HTTPS al Registry. Guarda el token en `cred_<ID>.txt` (carpeta actual, o `DIR_CRED`). |
| `2` Baja | `DELETE` por HTTPS. Borra `cred_<ID>.txt` y corta la conexión con Central. |
| `3` Autenticar / Re-autenticar | Conecta con Central usando la credencial. Sin alta previa, no conecta. Es la única forma de volver tras una revocación. |
| `4` Renovar token | `POST /registry/ws/{id}/token` con el token actual. |

Si al arrancar ya existe `cred_<ID>.txt`, el Monitor se autentica solo (así sobrevive a reinicios). Con la variable `AUTO_ALTA=1` hace además el alta sin usar el menú.

Batería automática (sistema levantado con `registry`): `bash pruebas/smoke.sh`.

---

## 🖥️ Front web en Node.js (`:3000`)

El panel ya no lo sirve Central: es un servidor **Node.js + Express** (`Front/`) que hace dos cosas.

1. **Sirve el panel** (`Front/public/index.html`).
2. **Consume API_Central**: lo que el navegador pide a `/api/...` lo pide el Front a API_Central (variable `API_CENTRAL_URL`) y devuelve la respuesta. El navegador solo habla con el Front.

El panel se refresca cada 1,5 s y muestra las estaciones (registro, estado, clave), operarios, errores e incidencias, clima y alertas, auditoría y eventos, con los botones de regar, bloquear, activar y revocar. Si Central se cae, el Front sigue en pie, responde `502` y el panel lo avisa; al volver Central se recupera solo.

```bash
docker compose up -d --build front            # con Docker (recomendado)
cd Front && npm install && npm start          # sin Docker: necesita Node 18+ y API_CENTRAL_URL si Central no está en localhost:8081
```

---

## 🌧️ Alertas de clima (API_Central, `:8081`)

Las enviará `WM_W` solo cuando cambie el tiempo de una ciudad. Central reacciona así:

| Petición | Si la estación... | Resultado |
| :--- | :--- | :--- |
| `PUT /api/alertas/{id}` | está disponible | `FUERA_DE_SERVICIO` (motivo `CLIMA`) y orden de parada al Engine |
| | está regando | el riego **termina con normalidad** y después pasa a `FUERA_DE_SERVICIO` (`CLIMA`) |
| | ya está fuera de servicio, en fuga o desconectada | la alerta queda apuntada; conserva su estado y su motivo |
| `DELETE /api/alertas/{id}` | estaba fuera por `CLIMA` | vuelve a `DISPONIBLE` |
| | estaba bloqueada a mano (`CENTRAL`) | **no** se reactiva |

Respuestas: `200` `{"idWS","alerta","resultado"}` · `400` sin id · `404` la estación no existe · `405` otro método. Con alerta activa no se puede regar ni activar la estación a mano.

```bash
curl -i -X PUT    localhost:8081/api/alertas/WS_01 -d '{"motivo":"Rain"}'   # el cuerpo es opcional
curl -i -X DELETE localhost:8081/api/alertas/WS_01
```

---

## 🔒 Seguridad de los canales, revocación y auditoría (R2)

| Canal | Protección |
| :--- | :--- |
| Monitor → Registry | HTTPS; el Monitor verifica el certificado con su truststore |
| Monitor ↔ Central (socket `:8080`) | TLS (`SSLServerSocket`). Primero `AUTH#id#token`: Central compara el hash del token y entrega una **clave AES-256 nueva**. Después, `PING`/`FUGA`/`FIN_FUGA` y sus respuestas van cifrados con esa clave (`ENC#<base64(iv‖cifrado+tag)>`, AES-GCM) dentro de la trama STX/ETX/LRC. Sin AUTH no se acepta nada, y cada conexión solo puede hablar de su propia estación. |
| Central ↔ Engine (Kafka) | `ordenes-riego`, `telemetria-estaciones` y las peticiones de la estación en `peticiones_riego` van cifradas con la clave de la WS. La clave del mensaje Kafka es el `idWS`, en claro. El Monitor le pasa la clave al Engine con `KEY#…` y la anula con `KEY_REVOKED`. Lo que no se puede descifrar se descarta y se audita (`MSG_NO_DESCIFRABLE`). El FO no tiene clave: sus mensajes van en claro. |

**Revocar una clave** (consola de Central: `8` / `revocar WS_01`, o el botón *Revocar* del panel): se para el riego si lo había, se borra la clave y la estación queda **FUERA DE SERVICIO (REVOCADA)**. En su siguiente PING, Central le responde `<NACK>#REAUTH`: el Monitor avisa, el Engine recibe `KEY_REVOKED` y deja de aceptar órdenes. **Solo la opción 3 del menú del Monitor** (re-autenticación manual) la devuelve a verde con una clave nueva. Si el Monitor se reinicia o reconecta solo, Central le responde `<NACK>#REVOCADA`.

**Causas de fuera de servicio** (cada una en su columna; no se pisan): bloqueo manual de Central → revocación → alerta de clima, en ese orden de prioridad. `ACTIVAR` solo quita el bloqueo manual; si queda otra causa, la estación sigue en naranja con ese motivo.

**Auditoría** (`common/AuditLog`): cada evento se guarda en `audit.log` (una línea JSON; en Docker, `/datos/audit.log`) y en la tabla `auditoria` (`GET /api/auditoria?limit=N`), con `ts, actor, ip, accion, descripcion, resultado`. Acciones: `AUTH_OK, AUTH_FAIL, ALTA_WS, BAJA_WS, MODIFICAR_WS, REVOCAR, FUGA, FIN_FUGA, BLOQUEO, ACTIVAR, ALERTA_CLIMA, FIN_ALERTA, RIEGO_INI, RIEGO_FIN, MSG_NO_DESCIFRABLE, ERROR`. La IP sale del socket (AUTH), de la cabecera Kafka `ip` (FO y Engine), del cliente HTTPS (Registry) o de `X-Forwarded-For` que añade el Front (API).

```bash
docker exec wm_central tail -f /datos/audit.log                          # auditoría en directo
curl -s 'localhost:8081/api/auditoria?limit=20'                          # o por la API
docker exec broker /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:29092 \
  --topic ordenes-riego --from-beginning --property print.key=true       # se ve WS_01 + ENC#... (nada en claro)
```

---

## 🧪 Guion de Pruebas Paso a Paso para la Defensa en Laboratorio

Una vez tengas el Panel abierto (`http://<IP_CENTRAL>:3000`), las estaciones en el Ordenador 2 y el operario `FO_01` en el Ordenador 3:

### Prueba 1: Registro y Colores de Estado Iniciales
* Con la BD vacía, el Dashboard Web no muestra ninguna estación: una WS no existe hasta que se da de alta.
* En el Monitor de `WS_01` pulsa **`1`** (Alta en Registry por HTTPS): la estación aparece en **GRIS (`DESCONECTADA`)** y se crea `cred_WS_01.txt`.
* Pulsa **`3`** (Autenticar): conecta con Central y pasa a **VERDE (`DISPONIBLE`)**.
* Pulsa **`2`** (Baja): desaparece del Dashboard y se borra su credencial.

### Prueba 2: Riego con Duración y Telemetría en Tiempo Real
* En la consola de `FO_01` (Ordenador 3), escribe:
  ```text
  WS_01#10
  ```
* `WM_Central` valida que `FO_01` existe en la tabla `operarios` de SQLite y que `WS_01` está `DISPONIBLE`.
* `WS_01` pasa a **VERDE PARPADEANDO (`REGANDO`)** en el Dashboard Web, mostrando en tiempo real el caudal (L/min), los litros acumulados y el operario `FO_01`.
* Al cumplirse los 10 segundos, `WM_Central` envía `PARAR_RIEGO#WS_01`, restaura `WS_01` a **VERDE (`DISPONIBLE`)** y `FO_01` recibe por pantalla:
  `FIN DE RIEGO en estación WS_01 | Resumen volumen total consumido: X.XX litros.`

### Prueba 3: Ejecución por Lotes (`tareas.txt`) con Pausa Reglamentaria de 4 Segundos
* En la consola de `FO_01`, escribe:
  ```text
  FILE#tareas.txt
  ```
* `WM_FO` envía el lote de órdenes de [`tareas.txt`](tareas.txt) a `WM_Central`, quien las encola y ejecuta secuencialmente dejando **exactamente 4 segundos de espera** entre el fin de un servicio y el comienzo del siguiente.

### Prueba 4: Simulación de Fuga (`KO`) en Pleno Riego y Recuperación (`OK`)
1. Pon a regar `WS_01` durante 30 segundos desde `FO_01`:
   ```text
   WS_01#30
   ```
2. En el Ordenador 2, ve a la terminal del Engine de `WS_01` (`docker attach ws01_engine` o ventana Java) y pulsa **`ENTER`**:
   * El Engine cambia su estado interno a `KO`.
   * En el siguiente segundo, el Monitor (`WM_WS_M`) detecta `KO` en el `STATUS_CHECK` y envía por socket `FUGA#WS_01` a `WM_Central`.
   * `WM_Central` **corta inmediatamente el agua** (`PARAR_RIEGO#WS_01`), cambia el estado a **ROJO (`FUGA`)** en la BD y en el Dashboard Web, y avisa en vivo al operario `FO_01`:
     `¡ALERTA! FUGA detectada en estación WS_01. Suministro cancelado inmediatamente.`
3. **Resolver la avería (`OK`)**:
   * Vuelve a pulsar **`ENTER`** en la terminal del Engine de `WS_01` (o pulsa el botón **"Resolver Avería (OK)"** en el Dashboard Web).
   * El Monitor detecta `OK`, envía `FIN_FUGA#WS_01` a Central y la estación vuelve a **VERDE (`DISPONIBLE`)**.

### Prueba 5: Gobierno Arbitrario desde `WM_Central` (Fuera de Servicio / Activación / Riego)
* Desde la consola de `WM_Central` (comandos `BLOQUEAR WS_02`, `ACTIVAR WS_02`, `REGAR WS_02 10`) o directamente desde los botones de cada tarjeta en el **panel web (`http://<IP_CENTRAL>:3000`)**:
  * Pulsa **"Bloquear (Fuera Servicio)"** en `WS_02`: la estación pasa a **NARANJA (`FUERA DE SERVICIO`)**.
  * Si `FO_01` intenta regar `WS_02#10`, recibe inmediatamente: `Riego DENEGADO en estación WS_02 (WS WS_02 no disponible. WS fuera de servicio (CENTRAL))`.
  * Pulsa **"Activar (Disponible)"** en `WS_02`: la estación vuelve a **VERDE (`DISPONIBLE`)**.

---

## 🧹 Comandos para Apagar y Limpiar Contenedores al Terminar

```powershell
# Apagar estaciones y operarios (laboratorio):
docker compose -f docker-compose.lab-ws.yml down
docker compose -f docker-compose.lab-fo.yml down

# Apagar la parte Cloud (en la instancia, con sudo; sin -v para conservar Kafka):
docker compose -f docker-compose.cloud.yml down

# Apagar escenario completo de 1 solo PC:
docker compose down
```