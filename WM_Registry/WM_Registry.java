import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * WM_Registry (#12, #15): API REST por HTTPS para dar de alta, consultar, modificar y dar de baja estaciones (WS).
 *
 * Una WS solo existe en el sistema si se registra aquí. Registry y Central comparten el mismo
 * fichero SQLite (decisión D2): Registry escribe las estaciones y Central las lee.
 *
 *   POST   /registry/ws             alta (X-Api-Key; devuelve el token una sola vez y su caducidad)
 *   GET    /registry/ws/{id}        consulta (pública: nunca devuelve secretos)
 *   PUT    /registry/ws/{id}        modificar ubicación / ciudad   (Bearer con el token VIGENTE de esa WS)
 *   DELETE /registry/ws/{id}        baja                           (Bearer de esa WS, aunque haya caducado, o X-Api-Key de administración)
 *   POST   /registry/ws/{id}/token  renovar el token               (Bearer de esa WS; vale aunque haya caducado)
 *
 * Autenticación de la API (B4, rúbrica: "consumible por quien se autentique correctamente"):
 *   - Alta: cabecera X-Api-Key igual a la variable REGISTRY_API_KEY (la conocen el Registry y los Monitores).
 *     Si la variable no está definida se permite el alta y se avisa al arrancar (modo desarrollo).
 *   - Resto de escrituras: "Authorization: Bearer <token>" de la propia estación. 401 si falta, 403 si no es suyo.
 *   - La baja admite además X-Api-Key = REGISTRY_API_KEY: es la salida si el Monitor perdió su token
 *     (p. ej. una renovación cuya respuesta no llegó). Sin ella no podría ni renovar (403) ni darse de alta (409).
 * Tokens con caducidad (B3): cred_expira = ahora + TOKEN_TTL_MIN minutos (1440 por defecto; 0 = no caducan).
 *
 * Uso: java WM_Registry [puerto] [ruta_bd]     (por defecto 8090 y watermanagement.db)
 * Solo HTTPS (D4): necesita certs/wm-keystore.p12 (se genera con certs/generar.sh). No hay modo HTTP.
 */
public class WM_Registry {

    private static final String RUTA = "/registry/ws";
    private static final String SUFIJO_TOKEN = "/token";
    // Acción de auditoría de la renovación: AuditLog no tiene constante para ella, se usa el literal
    private static final String RENOVAR_TOKEN = "RENOVAR_TOKEN";
    private static Connection bd;
    private static String apiKeyAlta = null;      // REGISTRY_API_KEY; null = altas sin proteger
    private static long ttlMs = 1440L * 60_000;   // TOKEN_TTL_MIN en ms; 0 = los tokens no caducan

    public static void main(String[] args) {
        try {
            arrancar(args);
        } catch (Exception e) {
            System.err.println("[REGISTRY] No puedo arrancar: " + e.getMessage());
            System.exit(1);
        }
    }

    private static void arrancar(String[] args) throws Exception {
        int puerto = (args.length >= 1) ? Integer.parseInt(args[0]) : 8090;
        String rutaBD = (args.length >= 2) ? args[1] : System.getenv().getOrDefault("RUTA_BD", "watermanagement.db");

        conectarBD(rutaBD);
        leerConfiguracionSeguridad();

        // HTTPS (#15): el servidor presenta el certificado del keystore; el tráfico (y el token) va cifrado
        HttpsServer servidor = HttpsServer.create(new InetSocketAddress(puerto), 0);
        servidor.setHttpsConfigurator(new HttpsConfigurator(TlsUtil.contextoServidor()));
        servidor.createContext(RUTA, WM_Registry::atender);
        servidor.setExecutor(Executors.newFixedThreadPool(4));
        servidor.start();
        System.out.println("[REGISTRY] API REST escuchando en https://0.0.0.0:" + puerto + RUTA + "  (BD: " + rutaBD + ")");
    }

    /** Clave de alta y vida de los tokens: fuera del código, por variables de entorno. */
    private static void leerConfiguracionSeguridad() {
        String clave = System.getenv("REGISTRY_API_KEY");
        apiKeyAlta = (clave == null || clave.isBlank()) ? null : clave.trim();
        if (apiKeyAlta == null) {
            System.out.println("[REGISTRY] AVISO: REGISTRY_API_KEY no está definida: altas sin proteger (cualquiera puede dar de alta una WS).");
        } else {
            System.out.println("[REGISTRY] Altas protegidas con clave de alta (cabecera X-Api-Key).");
        }
        String ttl = System.getenv("TOKEN_TTL_MIN");
        if (ttl != null && !ttl.isBlank()) {
            try {
                long min = Long.parseLong(ttl.trim());
                if (min < 0) throw new NumberFormatException();
                ttlMs = min * 60_000;
            } catch (NumberFormatException e) {
                System.out.println("[REGISTRY] AVISO: TOKEN_TTL_MIN='" + ttl + "' no es un número de minutos válido: uso 1440.");
            }
        }
        System.out.println("[REGISTRY] Vida de los tokens: " + (ttlMs == 0 ? "sin caducidad" : (ttlMs / 60_000) + " min"));
    }

    /** Caducidad de un token emitido ahora (epoch ms), o null si los tokens no caducan. */
    private static Long nuevaCaducidad() {
        return ttlMs == 0 ? null : System.currentTimeMillis() + ttlMs;
    }

    // ---------------------------------------------------------------- BD compartida

    private static void conectarBD(String rutaBD) throws SQLException {
        bd = DriverManager.getConnection("jdbc:sqlite:" + rutaBD);
        try (Statement st = bd.createStatement()) {
            // D2: dos procesos (Central y Registry) usan el mismo fichero.
            // WAL deja leer mientras otro escribe; busy_timeout espera en vez de fallar con "database is locked".
            st.execute("PRAGMA journal_mode=WAL;");
            st.execute("PRAGMA busy_timeout=5000;");
            // Por si Registry arranca antes que Central: mismo esquema que GestorCentral (#7).
            st.execute("CREATE TABLE IF NOT EXISTS estaciones ("
                    + "idWS TEXT PRIMARY KEY, ubicacion TEXT, estado TEXT, idFO TEXT, "
                    + "duracion INTEGER DEFAULT 0, fecha_inicio TEXT, ciudad TEXT, cred_hash TEXT, "
                    + "clave_aes TEXT, motivo_fs TEXT, alerta_clima INTEGER DEFAULT 0, "
                    + "pendiente_parada INTEGER DEFAULT 0, cred_expira INTEGER)");
            // B3: caducidad del token (epoch ms; NULL = no caduca). Si la tabla ya existía, se añade la columna.
            try { st.execute("ALTER TABLE estaciones ADD COLUMN cred_expira INTEGER"); } catch (SQLException ignored) {}
        }
        System.out.println("[REGISTRY] Conectado a la BD compartida (WAL activado).");
        AuditLog.iniciar(rutaBD);   // #27: altas, bajas y cambios quedan en la auditoría
    }

    // ---------------------------------------------------------------- Router

    /** Un único punto de entrada: decide qué hacer según el método HTTP y si la URL lleva {id}. */
    private static void atender(HttpExchange ex) throws IOException {
        try {
            String metodo = ex.getRequestMethod().toUpperCase();
            String id = idDeLaRuta(ex.getRequestURI().getPath());   // null si es /registry/ws a secas

            if (id == null && metodo.equals("POST")) {
                alta(ex);
            } else if (id != null && id.endsWith(SUFIJO_TOKEN) && metodo.equals("POST")) {
                renovar(ex, id.substring(0, id.length() - SUFIJO_TOKEN.length()));
            } else if (id != null && id.contains("/")) {
                responder(ex, 404, error("Ruta no encontrada: " + ex.getRequestURI().getPath()));
            } else if (id != null && metodo.equals("GET")) {
                consulta(ex, id);
            } else if (id != null && metodo.equals("PUT")) {
                modificar(ex, id);
            } else if (id != null && metodo.equals("DELETE")) {
                baja(ex, id);
            } else {
                responder(ex, 405, error("Método " + metodo + " no permitido en " + ex.getRequestURI().getPath()));
            }
        } catch (Exception e) {
            System.err.println("[REGISTRY] Error interno: " + e);
            responder(ex, 500, error("Error interno del Registry"));
        }
    }

    /** "/registry/ws" -> null ; "/registry/ws/WS_01" -> "WS_01" */
    private static String idDeLaRuta(String path) {
        String resto = path.substring(RUTA.length());
        if (resto.startsWith("/")) resto = resto.substring(1);
        if (resto.endsWith("/")) resto = resto.substring(0, resto.length() - 1);
        return resto.isEmpty() ? null : resto;
    }

    // ---------------------------------------------------------------- Operaciones

    /**
     * POST /registry/ws   cabecera X-Api-Key   cuerpo: {"idWS":"WS_01","ubicacion":"Parque Norte","ciudad":"Alicante"}
     *   201 {"idWS":..,"token":..,"expira":..}  alta hecha; el token se muestra UNA vez y en la BD solo queda su hash
     *   400 JSON o campos no válidos
     *   401 falta la clave de alta o no coincide
     *   409 ya existe una WS con ese id
     */
    private static void alta(HttpExchange ex) throws IOException, SQLException {
        // 0. B4: solo da altas quien conoce la clave de alta. Se mira antes que el cuerpo: sin clave no se valida nada
        if (apiKeyAlta != null) {
            String recibida = ex.getRequestHeaders().getFirst("X-Api-Key");
            if (recibida == null || recibida.isBlank()) {
                AuditLog.registrar("REGISTRY", ipDe(ex), AuditLog.AUTH_FAIL, "Alta sin clave de alta (X-Api-Key)", AuditLog.DENEGADO);
                responder(ex, 401, error("Falta la cabecera X-Api-Key con la clave de alta"));
                return;
            }
            if (!CredencialUtil.secretosIguales(recibida.trim(), apiKeyAlta)) {
                AuditLog.registrar("REGISTRY", ipDe(ex), AuditLog.AUTH_FAIL, "Alta con clave de alta (X-Api-Key) incorrecta", AuditLog.DENEGADO);
                responder(ex, 401, error("Clave de alta (X-Api-Key) incorrecta"));
                return;
            }
        }
        String cuerpo = leerCuerpo(ex);
        String idWS = campoJson(cuerpo, "idWS");
        String ubicacion = campoJson(cuerpo, "ubicacion");
        String ciudad = campoJson(cuerpo, "ciudad");

        // 1. Validar la entrada: nunca nos fiamos de lo que manda el cliente
        if (idWS == null || !idWS.matches("[A-Za-z0-9_-]{1,32}")) {
            responder(ex, 400, error("Falta 'idWS' o no es válido (letras, números, '_' o '-', máx. 32)"));
            return;
        }
        if (ciudad == null || ciudad.isBlank()) {
            responder(ex, 400, error("Falta 'ciudad' (la necesita WM_W para consultar el clima)"));
            return;
        }
        if (ubicacion == null) ubicacion = "";
        if (!textoValido(ubicacion) || !textoValido(ciudad)) {
            responder(ex, 400, error(TEXTO_NO_VALIDO));
            return;
        }

        // 2. Credencial (D3): token aleatorio para la WS; en la BD solo su hash
        String token = CredencialUtil.generarToken();
        String credHash = CredencialUtil.hash(token);
        Long expira = nuevaCaducidad();   // B3: el token caduca; se renueva con POST /registry/ws/{id}/token

        // 3. Guardar. La PRIMARY KEY de idWS hace que un duplicado falle aquí mismo (409),
        //    incluso si llegan dos altas iguales a la vez.
        String sql = "INSERT INTO estaciones (idWS, ubicacion, ciudad, estado, cred_hash, cred_expira) "
                   + "VALUES (?, ?, ?, 'DESCONECTADA', ?, ?)";
        synchronized (bd) {
            try (PreparedStatement ps = bd.prepareStatement(sql)) {
                ps.setString(1, idWS);
                ps.setString(2, ubicacion.trim());
                ps.setString(3, ciudad.trim());
                ps.setString(4, credHash);
                if (expira == null) ps.setNull(5, Types.INTEGER); else ps.setLong(5, expira);
                ps.executeUpdate();
            } catch (SQLException e) {
                if (e.getMessage() != null && (e.getMessage().contains("UNIQUE") || e.getMessage().contains("PRIMARY"))) {
                    AuditLog.registrar("REGISTRY", ipDe(ex), AuditLog.ALTA_WS, "Alta de " + idWS + " rechazada: ya existe", AuditLog.DENEGADO);
                    responder(ex, 409, error("Ya existe una estación con id " + idWS));
                    return;
                }
                throw e;
            }
        }

        AuditLog.registrar("REGISTRY", ipDe(ex), AuditLog.ALTA_WS, "Alta de " + idWS + " (" + ciudad.trim() + ")", AuditLog.OK);

        // 4. 201 Created + Location (dónde vive el recurso nuevo) + el token, por única vez, y cuándo caduca
        ex.getResponseHeaders().set("Location", RUTA + "/" + idWS);
        responder(ex, 201, "{\"idWS\":\"" + escapar(idWS) + "\","
                + "\"token\":\"" + token + "\","
                + "\"expira\":" + expira + ","
                + "\"aviso\":\"Guarda el token: no se volverá a mostrar\"}");
    }

    /**
     * GET /registry/ws/{id}
     *   200 {"idWS","ubicacion","ciudad","estado"}   (NUNCA el token ni su hash)
     *   404 no existe
     */
    private static void consulta(HttpExchange ex, String id) throws IOException, SQLException {
        String json = leerEstacion(id);
        if (json == null) {
            responder(ex, 404, error("No existe la estación " + id));
        } else {
            responder(ex, 200, json);
        }
    }

    /**
     * PUT /registry/ws/{id}   cuerpo: {"ubicacion":"..."} y/o {"ciudad":"..."}
     *   200 la estación ya modificada
     *   400 no viene ningún campo, o ciudad vacía
     *   401 sin token o con el token caducado / 403 el token no es de esta estación
     *   404 no existe
     * El id y la credencial no se cambian aquí: para eso, baja + alta (o renovar el token).
     */
    private static void modificar(HttpExchange ex, String id) throws IOException, SQLException {
        // B4: solo la propia estación, con su token vigente, cambia sus datos
        if (!autorizar(ex, id, "PUT", false)) return;
        String cuerpo = leerCuerpo(ex);
        String ubicacion = campoJson(cuerpo, "ubicacion");
        String ciudad = campoJson(cuerpo, "ciudad");

        if (ubicacion == null && ciudad == null) {
            responder(ex, 400, error("Indica 'ubicacion' y/o 'ciudad'"));
            return;
        }
        if (ciudad != null && ciudad.isBlank()) {
            responder(ex, 400, error("'ciudad' no puede estar vacía"));
            return;
        }

        if ((ubicacion != null && !textoValido(ubicacion)) || (ciudad != null && !textoValido(ciudad))) {
            responder(ex, 400, error(TEXTO_NO_VALIDO));
            return;
        }

        // COALESCE(?, columna): si el campo no viene (null), se queda el valor que había
        String sql = "UPDATE estaciones SET ubicacion = COALESCE(?, ubicacion), ciudad = COALESCE(?, ciudad) "
                   + "WHERE idWS = ?";
        int filas;
        synchronized (bd) {
            try (PreparedStatement ps = bd.prepareStatement(sql)) {
                ps.setString(1, ubicacion == null ? null : ubicacion.trim());
                ps.setString(2, ciudad == null ? null : ciudad.trim());
                ps.setString(3, id);
                filas = ps.executeUpdate();
            }
        }
        if (filas == 0) {
            responder(ex, 404, error("No existe la estación " + id));
            return;
        }
        AuditLog.registrar("REGISTRY", ipDe(ex), AuditLog.MODIFICAR_WS, "Modificada " + id
                + (ubicacion != null ? " ubicación='" + ubicacion.trim() + "'" : "") + (ciudad != null ? " ciudad='" + ciudad.trim() + "'" : ""), AuditLog.OK);
        responder(ex, 200, leerEstacion(id));
    }

    /**
     * DELETE /registry/ws/{id}
     *   204 borrada (sin cuerpo)
     *   401 sin token / 403 el token no es de esta estación (un token caducado SÍ vale para darse de baja)
     *   404 no existe
     *   409 está regando: primero hay que parar el riego
     * También vale la cabecera X-Api-Key de administración (= REGISTRY_API_KEY): si la renovación se perdió
     * por el camino, el Monitor ya no tiene un token válido y esta es su única forma de salir (Baja + Alta).
     */
    private static void baja(HttpExchange ex, String id) throws IOException, SQLException {
        boolean conClave = claveAdminValida(ex, id);
        if (!conClave && !autorizar(ex, id, "DELETE", true)) return;
        String como = conClave ? " (baja con clave de administración)" : "";
        synchronized (bd) {
            String estado = null;
            try (PreparedStatement ps = bd.prepareStatement("SELECT estado FROM estaciones WHERE idWS = ?")) {
                ps.setString(1, id);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        responder(ex, 404, error("No existe la estación " + id));
                        return;
                    }
                    estado = rs.getString("estado");
                }
            }
            if ("REGANDO".equalsIgnoreCase(estado)) {
                AuditLog.registrar("REGISTRY", ipDe(ex), AuditLog.BAJA_WS, "Baja de " + id + " rechazada: está regando" + como, AuditLog.DENEGADO);
                responder(ex, 409, error("La estación " + id + " está regando: para el riego antes de darla de baja"));
                return;
            }
            try (PreparedStatement ps = bd.prepareStatement("DELETE FROM estaciones WHERE idWS = ?")) {
                ps.setString(1, id);
                ps.executeUpdate();
            }
        }
        AuditLog.registrar("REGISTRY", ipDe(ex), AuditLog.BAJA_WS, "Baja de " + id + como, AuditLog.OK);
        responder(ex, 204, null);
    }

    /**
     * true si la petición trae X-Api-Key igual a REGISTRY_API_KEY (comparación en tiempo constante).
     * Sin clave configurada (modo desarrollo) no hay acceso de administración: se sigue con el Bearer.
     * Una clave incorrecta se audita solo si no viene Bearer (si viene, decide el Bearer y no se ensucia el log).
     */
    private static boolean claveAdminValida(HttpExchange ex, String id) {
        String recibida = ex.getRequestHeaders().getFirst("X-Api-Key");
        if (recibida == null || recibida.isBlank() || apiKeyAlta == null) return false;
        if (CredencialUtil.secretosIguales(recibida.trim(), apiKeyAlta)) return true;
        if (ex.getRequestHeaders().getFirst("Authorization") == null) {
            AuditLog.registrar("REGISTRY", ipDe(ex), AuditLog.AUTH_FAIL, "DELETE de " + id + " con clave de administración (X-Api-Key) incorrecta", AuditLog.DENEGADO);
        }
        return false;
    }

    /**
     * POST /registry/ws/{id}/token   cabecera Authorization: Bearer <token actual, aunque haya caducado>
     *   200 {"idWS","token","expira"}  token nuevo (el anterior deja de valer) y caducidad nueva
     *   401 sin token / 403 el token no es de esta estación / 404 no existe
     * B3: un token caducado se renueva sin baja + alta (que obligaría a parar el riego y a perder la fila).
     */
    private static void renovar(HttpExchange ex, String id) throws IOException, SQLException {
        if (!autorizar(ex, id, "RENOVAR", true)) return;
        String token = CredencialUtil.generarToken();
        Long expira = nuevaCaducidad();
        int filas;
        synchronized (bd) {
            try (PreparedStatement ps = bd.prepareStatement("UPDATE estaciones SET cred_hash = ?, cred_expira = ? WHERE idWS = ?")) {
                ps.setString(1, CredencialUtil.hash(token));
                if (expira == null) ps.setNull(2, Types.INTEGER); else ps.setLong(2, expira);
                ps.setString(3, id);
                filas = ps.executeUpdate();
            }
        }
        if (filas == 0) {   // la dieron de baja entre la comprobación y el UPDATE
            responder(ex, 404, error("No existe la estación " + id));
            return;
        }
        AuditLog.registrar("REGISTRY", ipDe(ex), RENOVAR_TOKEN, "Renovación de token de " + id
                + (expira == null ? " (sin caducidad)" : " (caduca " + Instant.ofEpochMilli(expira) + ")"), AuditLog.OK);
        responder(ex, 200, "{\"idWS\":\"" + escapar(id) + "\",\"token\":\"" + token + "\",\"expira\":" + expira + "}");
    }

    /**
     * B4: comprueba "Authorization: Bearer <token>" contra el hash guardado de ESA estación.
     * Si no vale, responde él mismo (401/403/404), lo audita y devuelve false.
     * caducadoVale: la baja y la renovación aceptan un token caducado (es suyo, solo ha caducado); el PUT no.
     * Orden: 401 sin token, 404 no existe, 403 no es su token, 401 caducado.
     */
    private static boolean autorizar(HttpExchange ex, String id, String operacion, boolean caducadoVale) throws IOException, SQLException {
        String cabecera = ex.getRequestHeaders().getFirst("Authorization");
        String token = (cabecera != null && cabecera.regionMatches(true, 0, "Bearer ", 0, 7)) ? cabecera.substring(7).trim() : null;
        if (token == null || token.isEmpty()) {
            AuditLog.registrar("REGISTRY", ipDe(ex), AuditLog.AUTH_FAIL, operacion + " de " + id + " sin token (Authorization: Bearer)", AuditLog.DENEGADO);
            ex.getResponseHeaders().set("WWW-Authenticate", "Bearer");
            responder(ex, 401, error("Falta la cabecera Authorization: Bearer <token de la estación>"));
            return false;
        }
        String credHash;
        Long expira;
        synchronized (bd) {
            try (PreparedStatement ps = bd.prepareStatement("SELECT cred_hash, cred_expira FROM estaciones WHERE idWS = ?")) {
                ps.setString(1, id);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        responder(ex, 404, error("No existe la estación " + id));
                        return false;
                    }
                    credHash = rs.getString("cred_hash");
                    long e = rs.getLong("cred_expira");
                    expira = rs.wasNull() ? null : e;
                }
            }
        }
        // CredencialUtil.coincide compara los hash en tiempo constante (MessageDigest.isEqual)
        if (!CredencialUtil.coincide(token, credHash)) {
            AuditLog.registrar("REGISTRY", ipDe(ex), AuditLog.AUTH_FAIL, operacion + " de " + id + " con un token que no es de esa estación", AuditLog.DENEGADO);
            responder(ex, 403, error("El token no corresponde a la estación " + id));
            return false;
        }
        if (!caducadoVale && CredencialUtil.caducado(expira)) {
            AuditLog.registrar("REGISTRY", ipDe(ex), AuditLog.AUTH_FAIL, operacion + " de " + id + " con el token caducado", AuditLog.DENEGADO);
            ex.getResponseHeaders().set("WWW-Authenticate", "Bearer error=\"invalid_token\", error_description=\"token caducado\"");
            responder(ex, 401, error("Token caducado: renuévalo con POST " + RUTA + "/" + id + SUFIJO_TOKEN));
            return false;
        }
        return true;
    }

    /** IP del cliente HTTPS que hace la petición (para la auditoría, #27). */
    private static String ipDe(HttpExchange ex) {
        return ex.getRemoteAddress().getAddress().getHostAddress();
    }

    /** JSON público de una estación, o null si no existe. Solo campos que se pueden enseñar. */
    private static String leerEstacion(String id) throws SQLException {
        String sql = "SELECT idWS, ubicacion, ciudad, estado FROM estaciones WHERE idWS = ?";
        synchronized (bd) {
            try (PreparedStatement ps = bd.prepareStatement(sql)) {
                ps.setString(1, id);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) return null;
                    return "{\"idWS\":\"" + escapar(rs.getString("idWS")) + "\","
                         + "\"ubicacion\":\"" + escapar(rs.getString("ubicacion")) + "\","
                         + "\"ciudad\":\"" + escapar(rs.getString("ciudad")) + "\","
                         + "\"estado\":\"" + escapar(rs.getString("estado")) + "\"}";
                }
            }
        }
    }

    // ---------------------------------------------------------------- Utilidades HTTP / JSON

    private static final String TEXTO_NO_VALIDO =
            "'ubicacion' y 'ciudad': máximo 80 caracteres y sin '#', comillas dobles, barra invertida ni saltos de línea";

    /**
     * Ubicación y ciudad viajan luego por el protocolo de sockets, donde '#' separa los campos,
     * y Central las mete en su JSON: no se admite nada que pueda romper ninguno de los dos.
     */
    static boolean textoValido(String s) {
        if (s.length() > 80) return false;
        for (char c : s.toCharArray()) {
            if (c == '#' || c == '"' || c == '\\' || Character.isISOControl(c)) return false;
        }
        return true;
    }

    static String leerCuerpo(HttpExchange ex) throws IOException {
        try (InputStream in = ex.getRequestBody()) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    static void responder(HttpExchange ex, int codigo, String json) throws IOException {
        byte[] cuerpo = (json == null) ? new byte[0] : json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
        // -1 = sin cuerpo (p. ej. 204 No Content)
        ex.sendResponseHeaders(codigo, cuerpo.length == 0 ? -1 : cuerpo.length);
        if (cuerpo.length > 0) {
            try (OutputStream os = ex.getResponseBody()) {
                os.write(cuerpo);
            }
        }
        ex.close();
        System.out.println("[REGISTRY] " + ex.getRequestMethod() + " " + ex.getRequestURI() + " -> " + codigo);
    }

    static String error(String mensaje) {
        return "{\"error\":\"" + escapar(mensaje) + "\"}";
    }

    /**
     * Lee un campo de texto de un JSON plano: campoJson("{\"idWS\":\"WS_01\"}", "idWS") -> "WS_01".
     * Devuelve null si no está. Suficiente para nuestros cuerpos (un nivel, valores string);
     * así no metemos una librería JSON solo para esto.
     */
    static String campoJson(String json, String clave) {
        if (json == null) return null;
        Matcher m = Pattern.compile("\"" + Pattern.quote(clave) + "\"\\s*:\\s*\"((?:[^\"\\\\]|\\\\.)*)\"").matcher(json);
        if (!m.find()) return null;
        return m.group(1).replace("\\\"", "\"").replace("\\\\", "\\");
    }

    /** Escapa comillas y barras para meter un texto dentro de un JSON. */
    static String escapar(String s) {
        return s == null ? "" : s.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
