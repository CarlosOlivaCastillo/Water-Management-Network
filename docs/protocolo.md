# Protocolo de Comunicación v2

## 1. Cambios respecto a la Entrega 1
- **Antes (R1):** `REGISTRO#<id>#<ubicacion>` realizaba el alta y la autenticación a la vez sin credenciales.
- **Ahora (R2):** El alta se realiza previamente vía HTTPS en `WM_Registry`, que devuelve un `token`. En el socket TCP/SSL con `WM_Central`, `REGISTRO` se sustituye por `AUTH`.

---

## 2. Protocolo Socket (`WM_WS_M` ↔ `WM_Central`)

### 2.1. Fase de Autenticación (sobre `SSLSocket`, sin cifrado AES)
El Monitor envía sus credenciales tras conectarse por `SSLSocket`:

- **Petición:**
  ```text
  AUTH#<id>#<token>
  ```

- **Respuestas posibles de `WM_Central`:**
  - `ACK#<claveAES>` → Autenticación correcta. Devuelve la clave simétrica AES-256 única de esa WS (en Base64).
  - `NACK#NO_REGISTRADA` → La WS no está dada de alta en la base de datos.
  - `NACK#CRED_INVALIDA` → El `token` no coincide con el registrado en `WM_Registry`.
  - `NACK#REAUTH` → La clave AES de la WS ha sido revocada; debe volver a autenticarse.

### 2.2. Fase Operacional (sobre `SSLSocket` + cifrado `AES-256-GCM`)
Una vez recibido `ACK#<claveAES>`, **todos los mensajes** entre `WM_WS_M` y `WM_Central` viajan cifrados con `claveAES` (`AES/GCM/NoPadding`, IV de 12 bytes + tag de 128 bits, codificado en Base64).

| Mensaje | Dirección | Cifrado | Descripción |
| :--- | :--- | :--- | :--- |
| `PING` | `WM_WS_M` → `WM_Central` | Sí (AES) | Heartbeat periódico para mantener estado activo. |
| `FUGA#<id>` | `WM_WS_M` → `WM_Central` | Sí (AES) | Notificación de fuga detectada en la estación. |
| `FIN_FUGA#<id>` | `WM_WS_M` → `WM_Central` | Sí (AES) | Notificación de fin de fuga / estación reparada. |

> **Nota:** Si `WM_Central` detecta que la clave de la WS fue revocada o falla el descifrado (`AEADBadTagException`), responde `NACK#REAUTH` y cierra la conexión.

---

## 3. Handshake Interno (`WM_WS_M` ↔ `WM_WS_E`)
Al conectarse `WM_WS_E` (Engine) al socket local de `WM_WS_M` (Monitor), el Monitor le entrega su identificador y la clave simétrica obtenida de Central:
- `idWS`
- `claveAES` (Base64)

Con estos datos, el Engine se suscribe y publica en sus topics de Kafka cifrando/descifrando con `claveAES`.

---

## 4. Tabla de Topics Kafka

| Topic | Emisor → Receptor | Cifrado | Formato / Contenido |
| :--- | :--- | :--- | :--- |
| `wm-central-to-ws` | `WM_Central` → `WM_WS_E` | **Sí (AES por WS)** | Órdenes de riego (`INICIAR_RIEGO`, `PARAR_RIEGO`) cifradas con la `claveAES` de la WS destino. |
| `wm-ws-to-central` | `WM_WS_E` → `WM_Central` | **Sí (AES por WS)** | Telemetría y estado de riego cifrados con la `claveAES` de la WS emisora + `ipOrigen`. |
| `wm-fo-to-central` | `WM_FO` → `WM_Central` | **No** | Peticiones de operarios (iniciar/parar riego) en claro + `ipOrigen`. |
| `wm-central-to-fo` | `WM_Central` → `WM_FO` | **No** | Confirmaciones y notificaciones de fin de riego hacia los operarios. |