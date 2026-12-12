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
import java.util.concurrent.Executors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * WM_Registry (#12, #15): API REST por HTTPS para dar de alta, consultar, modificar y dar de baja estaciones (WS).
 *
 * Una WS solo existe en el sistema si se registra aquí. Registry y Central comparten el mismo
 * fichero SQLite (decisión D2): Registry escribe las estaciones y Central las lee.
 *
 *   POST   /registry/ws          alta (devuelve el token una sola vez)
 *   GET    /registry/ws/{id}     consulta
 *   PUT    /registry/ws/{id}     modificar ubicación / ciudad
 *   DELETE /registry/ws/{id}     baja
 *
 * Uso: java WM_Registry [puerto] [ruta_bd]     (por defecto 8090 y watermanagement.db)
 * Solo HTTPS (D4): necesita certs/wm-keystore.p12 (se genera con certs/generar.sh). No hay modo HTTP.
 */
public class WM_Registry {

    private static final String RUTA = "/registry/ws";
    private static Connection bd;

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

        // HTTPS (#15): el servidor presenta el certificado del keystore; el tráfico (y el token) va cifrado
        HttpsServer servidor = HttpsServer.create(new InetSocketAddress(puerto), 0);
        servidor.setHttpsConfigurator(new HttpsConfigurator(TlsUtil.contextoServidor()));
        servidor.createContext(RUTA, WM_Registry::atender);
        servidor.setExecutor(Executors.newFixedThreadPool(4));
        servidor.start();
        System.out.println("[REGISTRY] API REST escuchando en https://0.0.0.0:" + puerto + RUTA + "  (BD: " + rutaBD + ")");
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
                    + "pendiente_parada INTEGER DEFAULT 0)");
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
     * POST /registry/ws   cuerpo: {"idWS":"WS_01","ubicacion":"Parque Norte","ciudad":"Alicante"}
     *   201 {"idWS":..,"token":..}  alta hecha; el token se muestra UNA vez y en la BD solo queda su hash
     *   400 JSON o campos no válidos
     *   409 ya existe una WS con ese id
     */
    private static void alta(HttpExchange ex) throws IOException, SQLException {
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

        // 3. Guardar. La PRIMARY KEY de idWS hace que un duplicado falle aquí mismo (409),
        //    incluso si llegan dos altas iguales a la vez.
        String sql = "INSERT INTO estaciones (idWS, ubicacion, ciudad, estado, cred_hash) "
                   + "VALUES (?, ?, ?, 'DESCONECTADA', ?)";
        synchronized (bd) {
            try (PreparedStatement ps = bd.prepareStatement(sql)) {
                ps.setString(1, idWS);
                ps.setString(2, ubicacion.trim());
                ps.setString(3, ciudad.trim());
                ps.setString(4, credHash);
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

        // 4. 201 Created + Location (dónde vive el recurso nuevo) + el token, por única vez
        ex.getResponseHeaders().set("Location", RUTA + "/" + idWS);
        responder(ex, 201, "{\"idWS\":\"" + escapar(idWS) + "\","
                + "\"token\":\"" + token + "\","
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
     *   404 no existe
     * El id y la credencial no se cambian aquí: para eso, baja + alta.
     */
    private static void modificar(HttpExchange ex, String id) throws IOException, SQLException {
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
     *   404 no existe
     *   409 está regando: primero hay que parar el riego
     */
    private static void baja(HttpExchange ex, String id) throws IOException, SQLException {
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
                AuditLog.registrar("REGISTRY", ipDe(ex), AuditLog.BAJA_WS, "Baja de " + id + " rechazada: está regando", AuditLog.DENEGADO);
                responder(ex, 409, error("La estación " + id + " está regando: para el riego antes de darla de baja"));
                return;
            }
            try (PreparedStatement ps = bd.prepareStatement("DELETE FROM estaciones WHERE idWS = ?")) {
                ps.setString(1, id);
                ps.executeUpdate();
            }
        }
        AuditLog.registrar("REGISTRY", ipDe(ex), AuditLog.BAJA_WS, "Baja de " + id, AuditLog.OK);
        responder(ex, 204, null);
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
