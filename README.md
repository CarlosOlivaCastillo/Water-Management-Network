# 💧 Water Management Network — Sistemas Distribuidos (UA 2026/2027)

<img width="1114" height="1141" alt="Arquitectura Water Management Network" src="https://github.com/user-attachments/assets/e484ad25-503a-478c-8dbc-7f162f316fa6" />

Sistema distribuido para la supervisión y gestión centralizada del riego en parques y jardines de una ciudad. Combina **Sockets TCP síncronos con protocolo `<STX><DATA><ETX><LRC>`** (registro de estaciones, *heartbeat* cada 1s y alerta inmediata de fugas) con **mensajería asíncrona en Apache Kafka** (peticiones de operarios, órdenes a electroválvulas y *streaming* de telemetría de caudal/litros en tiempo real) y **persistencia SQLite** con **Cuadro de Mandos Web en tiempo real**.

* **Autores:** Carlos Oliva Castillo (`50384072L`) y Nael Alba (`48804733K`)
* **Imágenes Oficiales Docker Hub (CI/CD):** `carlosolivaa/practica-aws:latest` / `carlosolivaa/wm-central:latest`
* **Documentación de Entrega:**
  * 📄 [Memoria Técnica Completa (`docs/MEMORIA_PRACTICA2.md`)](docs/MEMORIA_PRACTICA2.md)
  * 🤖 [Registro de Prompts de IA (`prompts/PROMPTS_IA.md`)](docs/PROMPTS_IA.md)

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

## 🚀 ESCENARIO 1: Probar con 3 Ordenadores en el Laboratorio (LAN)

Si estás en el laboratorio con **3 ordenadores en la misma red** (o en 2 ordenadores + AWS), tienes **scripts interactivos automáticos** y los **comandos manuales equivalentes**.

---

### 🖥️ ORDENADOR 1: Servidor Central + Kafka + Base de Datos + Registry + Panel web (`:3000`)

#### Opción 1A — Con Script Automático (Recomendado):
Abre PowerShell en la carpeta del proyecto y ejecuta:
```powershell
powershell -ExecutionPolicy Bypass -File .\lab_pc1_central.ps1
```
*(El script detecta automáticamente la IP de red de ese ordenador, te la muestra en grande para que la apuntes, y te deja elegir entre arrancar con Docker Compose o con Java).*

#### Opción 1B — Con Comandos Manuales (Docker Compose):
1. Averigua la IP de red del Ordenador 1 ejecutando `ipconfig` (por ejemplo, `172.20.43.100`).
2. Ejecuta:
   ```powershell
   $env:IP_PUBLICA_HOST="172.20.43.100"   # <-- Pon aquí la IP del Ordenador 1
   powershell -ExecutionPolicy Bypass -File .\certs\generar.ps1 172.20.43.100   # certificado válido para esa IP
   docker compose -f docker-compose.cloud.yml up -d --build
   ```
   Copia **`certs/wm-truststore.p12`** a la carpeta `certs/` del Ordenador de Estaciones (ver [Certificados](#-certificados-https-y-menú-del-monitor-r2)).
3. Abre el **Panel Web** en cualquier navegador: **`http://172.20.43.100:3000`**

#### Opción 1C — Si el Ordenador 1 es tu Instancia Cloud en AWS EC2 (`Cloud-WM`):
1. Enciende la instancia **`Cloud-WM`** en AWS Academy (`us-east-1`) y entra por SSH desde PowerShell:
   ```powershell
   ssh -i "C:\Users\carlo\Downloads\labsuser.pem" ubuntu@<IP_PUBLICA_AWS>
   ```
2. Pega este bloque dentro de la consola `ubuntu@...` de AWS:
   ```bash
   sudo swapon /swapfile 2>/dev/null || true
   PUBLIC_IP=$(curl -s http://checkip.amazonaws.com | tr -d '[:space:]')
   sudo docker rm -f kafka wm_central 2>/dev/null || true
   sudo docker pull carlosolivaa/practica-aws:latest

   sudo docker run -d --name kafka --restart unless-stopped -p 9092:9092 \
     -e KAFKA_HEAP_OPTS="-Xmx350M -Xms350M" \
     -e KAFKA_CFG_NODE_ID=0 \
     -e KAFKA_CFG_PROCESS_ROLES=controller,broker \
     -e KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
     -e KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
     -e KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=0@localhost:9093 \
     -e KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER \
     -e KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://$PUBLIC_IP:9092 \
     bitnamilegacy/kafka:3.7.0

   sudo docker run -d --name wm_central --restart unless-stopped -p 8080:8080 -p 8081:8081 \
     -e PUERTO_CENTRAL=8080 \
     -e IP_KAFKA=$PUBLIC_IP \
     -e PUERTO_KAFKA=9092 \
     -e PORT=8081 \
     carlosolivaa/practica-aws:latest

   echo "Dashboard Web listo en: http://$PUBLIC_IP:8081"
   ```

---

### 🌱 ORDENADOR DE ESTACIONES: Estaciones de Riego (`WS_01` y `WS_02`)

#### Opción A — Con el Script Interactivo de Laboratorio (Recomendado):
Abre PowerShell en la carpeta del proyecto y ejecuta:
```powershell
powershell -ExecutionPolicy Bypass -File .\1_LAB_ESTACIONES.ps1
```
* **¿Qué hace este script?**
  1. Te pide por pantalla la **IP de Amazon AWS** (o `ENTER` si pruebas en `localhost`).
  2. Abre el navegador en `http://<IP_AWS>:3000` y lanza 4 terminales independientes con **nombre propio en la barra de título de Windows**:
     * `[MONITOR WS_01] - Puerto 5001`
     * `[ENGINE WS_01] - PULSA ENTER PARA FUGA`
     * `[MONITOR WS_02] - Puerto 5002`
     * `[ENGINE WS_02] - PULSA ENTER PARA FUGA`
  3. Deja abierto un **menú rápido de corrección** para:
     * `[1]` Desplegar al vuelo una nueva estación `WS_03`.
     * `[2]` Lanzar una estación nueva (`WS_99`) sin dar de alta: no puede conectarse hasta que se registre desde su menú.
     * `[3]` / `[4]` Reabrir un Monitor o un Engine tras haberlo cerrado con `Ctrl+C`.

  4. **R2:** en la ventana de cada Monitor, pulsa **`1`** (Alta en Registry) y **`3`** (Autenticar en Central).

#### Opción B — Con Comandos Manuales en Java:
Monitor: `WM_WS_M <Puerto_Engine> <IP_Central> <Puerto_Central> <ID_WS> [Ubicacion] [Ciudad] [IP_Registry] [Puerto_Registry]` *(por defecto: `Alicante`, la IP de Central y `8090`)*.
* **En Windows (separador `;`):**
  ```powershell
  java -cp "out/ws;lib/*" WM_WS_M 5001 <IP_AWS> 8080 WS_01
  java -cp "out/ws;lib/*" WM_WS_E <IP_AWS> 9092 localhost 5001   # el ID lo recibe del Monitor (HELLO)
  ```
* **En Ubuntu / Linux (separador `:`):**
  ```bash
  java -cp "out/ws:lib/*" WM_WS_M 5001 <IP_AWS> 8080 WS_01
  java -cp "out/ws:lib/*" WM_WS_E <IP_AWS> 9092 localhost 5001   # el ID lo recibe del Monitor (HELLO)
  ```

---

### 👷 ORDENADOR DE OPERARIOS: Operarios de Campo (`FO_01` y `FO_02`)

#### Opción A — Con el Script Interactivo de Laboratorio (Recomendado):
Abre PowerShell en el ordenador de operarios y ejecuta:
```powershell
powershell -ExecutionPolicy Bypass -File .\2_LAB_OPERARIOS.ps1
```
* **¿Qué hace este script?**
  1. Te pide por pantalla la **IP de Amazon AWS** (o `ENTER` para `localhost`).
  2. Abre las consolas de **`FO_01`** y **`FO_02`** con el título de ventana **`[FIELD OPERATOR FO_01] - CONSOLA OPERARIO`** y **`[FIELD OPERATOR FO_02] - CONSOLA OPERARIO`** para localizarlas al instante en la barra de tareas.
  3. Deja abierto un **menú rápido** para reabrir `FO_01` tras cerrarlo a mitad de un riego, lanzar `FO_03` o ejecutar automáticamente el lote `tareas.txt`.

#### Opción B — Con Comandos Manuales en Java:
* **En Windows (separador `;`):**
  ```powershell
  java -cp "out/fo;lib/*" WM_FO <IP_AWS> 9092 FO_01
  ```
* **En Ubuntu / Linux (separador `:`):**
  ```bash
  java -cp "out/fo:lib/*" WM_FO <IP_AWS> 9092 FO_01
  ```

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

2. **O en 4 terminales Java locales con 1 clic (`arrancar_todo.ps1`)**:
   ```powershell
   docker compose up -d broker
   powershell -ExecutionPolicy Bypass -File .\arrancar_todo.ps1
   ```

3. **O levantar las 7 estaciones en procesos Java locales (`arrancar_7_estaciones.ps1`)**:
   ```powershell
   powershell -ExecutionPolicy Bypass -File .\arrancar_7_estaciones.ps1
   ```

---

## 📇 WM_Registry: API REST de estaciones (HTTPS `:8090`)

Una estación solo existe si se da de alta aquí. En el alta se genera su **token**: se muestra **una sola vez** y en la BD solo queda su hash SHA-256. El Registry **solo habla HTTPS**.

| Acción | Petición | Respuestas |
| :--- | :--- | :--- |
| Alta | `POST /registry/ws` `{"idWS","ubicacion","ciudad"}` | `201` + `Location` + token · `400` datos no válidos · `409` ya existe |
| Consulta | `GET /registry/ws/{id}` | `200` `{idWS,ubicacion,ciudad,estado}` · `404` |
| Modificar | `PUT /registry/ws/{id}` `{"ubicacion"?,"ciudad"?}` | `200` · `400` · `404` |
| Baja | `DELETE /registry/ws/{id}` | `204` · `404` · `409` si está regando |

Lo normal es usarlo desde el **menú del Monitor**. A mano, con `curl` (`--cacert` = fíate solo de nuestro certificado):
```bash
curl -i --cacert certs/wm-cert.pem https://localhost:8090/registry/ws/WS_01
curl -i --cacert certs/wm-cert.pem -X PUT https://localhost:8090/registry/ws/WS_01 -d '{"ciudad":"Elche"}'
curl -i --cacert certs/wm-cert.pem -X POST https://localhost:8090/registry/ws -d '{"idWS":"WS_08","ubicacion":"Parque Nuevo","ciudad":"Alicante"}'
curl -i --cacert certs/wm-cert.pem -X DELETE https://localhost:8090/registry/ws/WS_08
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
| `3` Autenticar / Re-autenticar | Conecta con Central usando la credencial. Sin alta previa, no conecta. |

Si al arrancar ya existe `cred_<ID>.txt`, el Monitor se autentica solo (así sobrevive a reinicios). Con la variable `AUTO_ALTA=1` hace además el alta sin usar el menú.

Batería automática (sistema levantado con `registry`): `bash pruebas/smoke.sh`.

---

## 🖥️ Front web en Node.js (`:3000`)

El panel ya no lo sirve Central: es un servidor **Node.js + Express** (`Front/`) que hace dos cosas.

1. **Sirve el panel** (`Front/public/index.html`).
2. **Consume API_Central**: lo que el navegador pide a `/api/...` lo pide el Front a API_Central (variable `API_CENTRAL_URL`) y devuelve la respuesta. El navegador solo habla con el Front.

El panel se refresca cada 1,5 s y muestra las estaciones (registro, estado, clave), operarios, errores e incidencias, clima y alertas, auditoría y eventos, con los botones de regar, bloquear, activar y revocar. Si Central se cae, el Front sigue en pie, responde `502` y el panel lo avisa; al volver Central se recupera solo.

Las partes que dependen de endpoints que API_Central aún no tiene (`/api/operarios`, `/api/clima`, `/api/auditoria`, acción `REVOCAR`) aparecen como pendientes y se activan solas cuando existan.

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
* Desde la consola de `WM_Central` (comandos `BLOQUEAR WS_02`, `ACTIVAR WS_02`, `REGAR WS_02 10`) o directamente desde los botones de cada tarjeta en el **Dashboard Web (`http://<IP_CENTRAL>:8081`)**:
  * Pulsa **"Bloquear (Fuera Servicio)"** en `WS_02`: la estación pasa a **NARANJA (`FUERA DE SERVICIO`)**.
  * Si `FO_01` intenta regar `WS_02#10`, recibe inmediatamente: `Riego DENEGADO en estación WS_02`.
  * Pulsa **"Activar (Disponible)"** en `WS_02`: la estación vuelve a **VERDE (`DISPONIBLE`)**.

---

## 🧹 Comandos para Apagar y Limpiar Contenedores al Terminar

```powershell
# Apagar estaciones (Ordenador 2):
docker compose -f docker-compose.lab-ws.yml down

# Apagar Central y Kafka local (Ordenador 1):
docker compose -f docker-compose.cloud.yml down

# Apagar escenario completo de 1 solo PC:
docker compose down
```