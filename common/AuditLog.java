import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/**
 * Auditoría (decisión D10, #26). Cada evento se guarda en DOS sitios:
 *   - audit.log: una línea JSON por evento (fácil de leer con tail o grep, y sobrevive aunque falle la BD)
 *   - tabla auditoria de la BD compartida: es lo que devuelve GET /api/auditoria
 *
 * Campos: ts, actor (quién: idWS, idFO, CENTRAL, API...), ip (desde dónde), accion (catálogo de abajo),
 * descripcion y resultado (OK, DENEGADO, ERROR...).
 *
 * La usan Central y Registry. Cada proceso llama una vez a iniciar(rutaBD) al arrancar.
 * Ruta del fichero: variable AUDIT_LOG (por defecto audit.log en la carpeta actual).
 */
public final class AuditLog {

    // ---- Catálogo de acciones auditables (#26)
    public static final String AUTH_OK = "AUTH_OK";
    public static final String AUTH_FAIL = "AUTH_FAIL";
    public static final String ALTA_WS = "ALTA_WS";
    public static final String BAJA_WS = "BAJA_WS";
    public static final String MODIFICAR_WS = "MODIFICAR_WS";
    public static final String REVOCAR = "REVOCAR";
    public static final String FUGA = "FUGA";
    public static final String FIN_FUGA = "FIN_FUGA";
    public static final String BLOQUEO = "BLOQUEO";
    public static final String ACTIVAR = "ACTIVAR";
    public static final String ALERTA_CLIMA = "ALERTA_CLIMA";
    public static final String FIN_ALERTA = "FIN_ALERTA";
    public static final String RIEGO_INI = "RIEGO_INI";
    public static final String RIEGO_FIN = "RIEGO_FIN";
    public static final String MSG_NO_DESCIFRABLE = "MSG_NO_DESCIFRABLE";
    public static final String ERROR = "ERROR";

    public static final String OK = "OK";
    public static final String DENEGADO = "DENEGADO";

    private static final DateTimeFormatter FORMATO_TS = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static Connection bd = null;
    private static Path fichero = Paths.get(env("AUDIT_LOG", "audit.log"));

    private AuditLog() {}

    /** Abre su propia conexión a la BD compartida y se asegura de que la tabla tiene todas las columnas. */
    public static synchronized void iniciar(String rutaBD) {
        try {
            bd = DriverManager.getConnection("jdbc:sqlite:" + rutaBD);
            try (Statement st = bd.createStatement()) {
                st.execute("PRAGMA journal_mode=WAL;");
                st.execute("PRAGMA busy_timeout=5000;");
                st.execute("CREATE TABLE IF NOT EXISTS auditoria (id INTEGER PRIMARY KEY AUTOINCREMENT, "
                        + "timestamp TEXT, origen_ip TEXT, accion TEXT, detalle TEXT, actor TEXT, resultado TEXT)");
                // La tabla de la #7 no tenía actor ni resultado: se añaden si faltan
                try { st.execute("ALTER TABLE auditoria ADD COLUMN actor TEXT"); } catch (SQLException ignored) {}
                try { st.execute("ALTER TABLE auditoria ADD COLUMN resultado TEXT"); } catch (SQLException ignored) {}
            }
            Path padre = fichero.toAbsolutePath().getParent();
            if (padre != null) Files.createDirectories(padre);
            System.out.println("[AUDIT] Auditoría activa: tabla auditoria + " + fichero.toAbsolutePath());
        } catch (SQLException | IOException e) {
            System.err.println("[AUDIT] No se pudo preparar la BD de auditoría (" + e.getMessage() + "). Se seguirá escribiendo en " + fichero);
            bd = null;
        }
    }

    /** Registra un evento. Nunca lanza excepción: un fallo de auditoría no debe tumbar el sistema. */
    public static synchronized void registrar(String actor, String ip, String accion, String descripcion, String resultado) {
        String ts = LocalDateTime.now().format(FORMATO_TS);
        actor = (actor == null || actor.isBlank()) ? "desconocido" : actor;
        ip = (ip == null || ip.isBlank()) ? "desconocida" : ip;
        descripcion = (descripcion == null) ? "" : descripcion;
        resultado = (resultado == null) ? OK : resultado;

        String linea = "{\"ts\":\"" + ts + "\",\"actor\":\"" + esc(actor) + "\",\"ip\":\"" + esc(ip)
                + "\",\"accion\":\"" + esc(accion) + "\",\"descripcion\":\"" + esc(descripcion)
                + "\",\"resultado\":\"" + esc(resultado) + "\"}" + System.lineSeparator();
        try {
            Files.writeString(fichero, linea, StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.err.println("[AUDIT] No se pudo escribir en " + fichero + ": " + e.getMessage());
        }

        if (bd != null) {
            String sql = "INSERT INTO auditoria (timestamp, origen_ip, accion, detalle, actor, resultado) VALUES (?, ?, ?, ?, ?, ?)";
            try (PreparedStatement ps = bd.prepareStatement(sql)) {
                ps.setString(1, ts);
                ps.setString(2, ip);
                ps.setString(3, accion);
                ps.setString(4, descripcion);
                ps.setString(5, actor);
                ps.setString(6, resultado);
                ps.executeUpdate();
            } catch (SQLException e) {
                System.err.println("[AUDIT] No se pudo guardar en la tabla auditoria: " + e.getMessage());
            }
        }
        System.out.println("[AUDIT] " + accion + " | " + actor + " @ " + ip + " | " + resultado + " | " + descripcion);
    }

    /** Escapa un texto para meterlo entre comillas en un JSON (\\, comillas y caracteres de control). */
    public static String escaparJson(String s) {
        return s == null ? "" : esc(s);
    }

    private static String esc(String s) {
        StringBuilder sb = new StringBuilder(s.length());
        for (char c : s.toCharArray()) {
            switch (c) {
                case '"':  sb.append("\\\""); break;
                case '\\': sb.append("\\\\"); break;
                case '\n': sb.append("\\n"); break;
                case '\r': sb.append("\\r"); break;
                case '\t': sb.append("\\t"); break;
                default:
                    if (c < 0x20) sb.append(String.format("\\u%04x", (int) c)); else sb.append(c);
            }
        }
        return sb.toString();
    }

    private static String env(String nombre, String porDefecto) {
        String v = System.getenv(nombre);
        return (v == null || v.isBlank()) ? porDefecto : v;
    }
}
