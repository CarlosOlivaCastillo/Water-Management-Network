import java.sql.*;
import java.util.*;

public final class GestorCentral {
    private static GestorCentral instancia;
    private Connection conexionBBDD;

    private GestorCentral() {
        try {
            // Cargar el driver JDBC
            Class.forName("org.sqlite.JDBC");
            // Establecer la conexión a la base de datos
            // RUTA_BD: fichero compartido con WM_Registry (D2). En Docker apunta al volumen común.
            String rutaBD = System.getenv().getOrDefault("RUTA_BD", "watermanagement.db");
            conexionBBDD = DriverManager.getConnection("jdbc:sqlite:" + rutaBD);
            try(Statement st = conexionBBDD.createStatement()) {
                st.execute("PRAGMA journal_mode=WAL;");
                st.execute("PRAGMA busy_timeout=5000;");
            }
            crearTablasIniciales();
            AuditLog.iniciar(rutaBD);   // #26: misma BD, su propia conexión
        } catch (ClassNotFoundException | SQLException e) {
            System.out.println("ERROR al conectar con la base de datos: " + e.getMessage());
        }
    }

    public void crearTablasIniciales() {
        String sqlEstaciones = "CREATE TABLE IF NOT EXISTS estaciones ("
                + "idWS TEXT PRIMARY KEY, "
                + "ubicacion TEXT, "
                + "estado TEXT, "
                + "idFO TEXT, " // PARA GUARDAR QUIEN ACTIVA EL RIEGO
                + "duracion INTEGER DEFAULT 0, "
                + "fecha_inicio TEXT, "
                + "ciudad TEXT, "
                + "cred_hash TEXT, "
                + "clave_aes TEXT, "
                + "motivo_fs TEXT, "
                + "alerta_clima INTEGER DEFAULT 0, "
                + "pendiente_parada INTEGER DEFAULT 0, "
                + "cred_expira INTEGER" // B3: caducidad del token (epoch ms; NULL = no caduca). La rellena el Registry
                + ");";
        String sqlOperarios = "CREATE TABLE IF NOT EXISTS operarios ("
                + "idFO TEXT PRIMARY KEY, "
                + "nombre TEXT"
                + ");";
        String sqlAuditoria = "CREATE TABLE IF NOT EXISTS auditoria ("
                + "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                + "timestamp TEXT, "
                + "origen_ip TEXT, "
                + "accion TEXT, "
                + "detalle TEXT"
                + ");";
        String sqlRiegos = "CREATE TABLE IF NOT EXISTS riegos ("
                + "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                + "idWS TEXT, "
                + "idFO TEXT, "
                + "inicio TEXT, "
                + "fin TEXT, "
                + "duracion INTEGER, "
                + "estado TEXT"
                + ");";
        try (Statement pstmt = conexionBBDD.createStatement()) {
            pstmt.execute(sqlEstaciones);
            pstmt.execute(sqlOperarios);
            pstmt.execute(sqlAuditoria);
            pstmt.execute(sqlRiegos);
            // Asegurar columnas nuevas si la BD ya existía
            try { pstmt.execute("ALTER TABLE estaciones ADD COLUMN duracion INTEGER DEFAULT 0"); } catch (SQLException ignored) {}
            try { pstmt.execute("ALTER TABLE estaciones ADD COLUMN fecha_inicio TEXT"); } catch (SQLException ignored) {}
            try { pstmt.execute("ALTER TABLE estaciones ADD COLUMN ciudad TEXT"); } catch (SQLException ignored) {}
            try { pstmt.execute("ALTER TABLE estaciones ADD COLUMN cred_hash TEXT"); } catch (SQLException ignored) {}
            try { pstmt.execute("ALTER TABLE estaciones ADD COLUMN clave_aes TEXT"); } catch (SQLException ignored) {}
            try { pstmt.execute("ALTER TABLE estaciones ADD COLUMN motivo_fs TEXT"); } catch (SQLException ignored) {}
            try { pstmt.execute("ALTER TABLE estaciones ADD COLUMN alerta_clima INTEGER DEFAULT 0"); } catch (SQLException ignored) {}
            try { pstmt.execute("ALTER TABLE estaciones ADD COLUMN pendiente_parada INTEGER DEFAULT 0"); } catch (SQLException ignored) {}
            // D9: cada causa de FUERA_DE_SERVICIO en su propia columna, para que una no pise a otra
            try { pstmt.execute("ALTER TABLE estaciones ADD COLUMN bloqueo_central INTEGER DEFAULT 0"); } catch (SQLException ignored) {}
            try { pstmt.execute("ALTER TABLE estaciones ADD COLUMN revocada INTEGER DEFAULT 0"); } catch (SQLException ignored) {}
            try { pstmt.execute("ALTER TABLE estaciones ADD COLUMN cred_expira INTEGER"); } catch (SQLException ignored) {}

            pstmt.execute("INSERT OR IGNORE INTO operarios (idFO, nombre) VALUES ('FO_01', 'Operario Norte')");
            pstmt.execute("INSERT OR IGNORE INTO operarios (idFO, nombre) VALUES ('FO_02', 'Operario Sur')");
            pstmt.execute("INSERT OR IGNORE INTO operarios (idFO, nombre) VALUES ('FO_03', 'Operario Este')");
            pstmt.execute("INSERT OR IGNORE INTO operarios (idFO, nombre) VALUES ('FO_04', 'Operario Oeste')");
            pstmt.execute("INSERT OR IGNORE INTO operarios (idFO, nombre) VALUES ('FO_05', 'Operario Central')");
            pstmt.execute("INSERT OR IGNORE INTO operarios (idFO, nombre) VALUES ('WEB_PANEL', 'Panel Web Central')");
            pstmt.execute("INSERT OR IGNORE INTO operarios (idFO, nombre) VALUES ('CENTRAL', 'Consola Central')");
        } catch (SQLException e) {
            System.out.println("ERROR al crear las tablas: " + e.getMessage());
        }
    }

    public static synchronized GestorCentral getInstance() {
        if (instancia == null) {
            instancia = new GestorCentral();
        }
        return instancia;
    }

    public synchronized boolean cargarDatos() {
        try {
            /*
            // 1. Eliminar estaciones de prueba antiguas
            String sqlClean = "DELETE FROM estaciones WHERE idWS LIKE '%TEST%' OR idWS LIKE '%E2E%'";
            try (PreparedStatement pstmt = conexionBBDD.prepareStatement(sqlClean)) {
                pstmt.executeUpdate();
            }
            */
            // 2. Marcar estaciones como DESCONECTADA al reiniciar Central
            // Las causas de FS (bloqueo_central, revocada, alerta_clima) sobreviven al reinicio de Central
            String com = "UPDATE estaciones SET estado = 'DESCONECTADA', idFO = NULL, duracion = 0, fecha_inicio = NULL, pendiente_parada = 0";
            try (PreparedStatement pstmt = conexionBBDD.prepareStatement(com)) {
                pstmt.executeUpdate();
            }
            try (PreparedStatement pstmt = conexionBBDD.prepareStatement(
                    "UPDATE riegos SET estado = 'INTERRUMPIDO', fin = datetime('now', 'localtime') WHERE estado = 'REGANDO'")) {
                pstmt.executeUpdate();
            }

            // 3. Inicializar las 7 estaciones oficiales si no existen
            /*String[][] estacionesBase = {
                {"WS_01", "Parque Central - Norte"},
                {"WS_02", "Parque Central - Sur"},
                {"WS_03", "Jardines del Prado"},
                {"WS_04", "Av. de las Palmeras"},
                {"WS_05", "Plaza Mayor"},
                {"WS_06", "Parque Fluvial Este"},
                {"WS_07", "Vivero Municipal"}
            };
            

            String sqlInsert = "INSERT OR IGNORE INTO estaciones (idWS, estado, ubicacion, idFO, duracion, fecha_inicio) VALUES (?, 'DESCONECTADA', ?, NULL, 0, NULL)";
            try (PreparedStatement pstmt = conexionBBDD.prepareStatement(sqlInsert)) {
                for (String[] est : estacionesBase) {
                    pstmt.setString(1, est[0]);
                    pstmt.setString(2, est[1]);
                    pstmt.executeUpdate();
                }
            }
            */

            return true;
        } catch (SQLException e) {
            System.out.println("ERROR al cargar los datos: " + e.getMessage());
            return false;
        }
    }

    public synchronized boolean validarOperario(String idFO) {
        if (idFO == null || idFO.isEmpty()) {
            return false;
        }
        if (idFO.equalsIgnoreCase("CENTRAL") || idFO.equalsIgnoreCase("WEB_PANEL")) {
            return true;
        }
        String com = "SELECT idFO FROM operarios WHERE idFO = ?";
        try (PreparedStatement pstmt = conexionBBDD.prepareStatement(com)) {
            pstmt.setString(1, idFO);
            try (ResultSet rs = pstmt.executeQuery()) {
                if (rs.next()) return true;
            }
        } catch (SQLException e) {
            System.out.println("ERROR al validar operario: " + e.getMessage());
            return false;
        }
        // Operario nuevo con formato FO_<n> (p. ej. FO_06): se da de alta solo, para poder lanzar tantos FO
        // como hagan falta sin tocar la BD. Cualquier otro identificador se sigue rechazando.
        if (!idFO.matches("FO_\\d{1,4}")) return false;
        try (PreparedStatement ins = conexionBBDD.prepareStatement("INSERT OR IGNORE INTO operarios (idFO, nombre) VALUES (?, ?)")) {
            ins.setString(1, idFO);
            ins.setString(2, "Operario " + idFO);
            ins.executeUpdate();
            System.out.println("[CENTRAL] Operario nuevo dado de alta: " + idFO);
            return true;
        } catch (SQLException e) {
            System.out.println("ERROR al dar de alta el operario " + idFO + ": " + e.getMessage());
            return false;
        }
    }

    /**
     * Por qué no se puede regar ahora en idWS (para el FO, la consola, el panel y la auditoría).
     * Ej.: "WS WS_01 no disponible. WS fuera de servicio (CLIMA)" o "WS WS_02 no disponible: REGANDO".
     */
    public synchronized String motivoDenegacion(String idWS, String idFO) {
        if (!validarOperario(idFO)) return "operario " + idFO + " no válido";
        String estado = leerCampo(idWS, "estado");
        if (estado == null) return "WS " + idWS + " no existe (no está dada de alta)";
        if (FS.equals(estado)) {
            String motivo = leerCampo(idWS, "motivo_fs");
            return "WS " + idWS + " no disponible. WS fuera de servicio" + (motivo != null ? " (" + motivo + ")" : "");
        }
        if ("DISPONIBLE".equals(estado)) return "WS " + idWS + " no disponible en este momento";
        return "WS " + idWS + " no disponible: " + estado;
    }

    public synchronized String procesarPeticion(String mensaje) {
        boolean esvalido = false;
        if (mensaje == null || mensaje.trim().isEmpty()) {
            return "<NACK>";
        }
        String[] partes = mensaje.split("#");
        String peticion = partes[0].trim();

        switch (peticion) {
            // REGISTRO#id#ubicacion (R1) ya no existe: sin token cualquiera podría hacerse pasar por una WS.
            // Ahora la única entrada es AUTH#id#token (#16), y llega a "default" -> <NACK>.
            case "PING": {
                esvalido = true;
                break;
            }
            case "START_RIEGO": {
                // START_RIEGO#IDWS#IDFO#DURACION
                if (partes.length == 4) {
                    String idWS = partes[1].trim();
                    String idFO = partes[2].trim();
                    int duracion;
                    try {
                        duracion = Integer.parseInt(partes[3].trim());
                    } catch (NumberFormatException e) {
                        return "<NACK>";
                    }
                    if (validarOperario(idFO)) {
                        esvalido = autorizarRiego(idWS, idFO, duracion);
                    }
                }
                break;
            }
            case "AVERIA":
            case "FUGA": {
                // AVERIA#IDWS o FUGA#IDWS
                if (partes.length == 2) {
                    String idWS = partes[1].trim();
                    String actual = estaRegando(idWS) ? "R" : "D";
                    String operario = obtenerOperario(idWS);
                    // esvalido = actualizarEstado(idWS, "FUGA");
                    esvalido = cambiarEstado(idWS, "FUGA", null);
                    String res = esvalido ? "<ACK>" : "<NACK>";
                    return res + "#" + actual + (operario != null ? "#" + operario : "");
                }
                break;
            }
            case "STOP_RIEGO": {
                // STOP_RIEGO#IDWS[#idFO]
                if (partes.length >= 2) {
                    String idWS = partes[1].trim();
                    esvalido = finalizarRiego(idWS);
                }
                break;
            }
            case "DESCONEXION": {
                if (partes.length == 2) {
                    String idWS = partes[1].trim();
                    // esvalido = actualizarEstado(idWS, "DESCONECTADA");
                    esvalido = cambiarEstado(idWS, "DESCONECTADA", null);
                }
                break;
            }
            case "BLOQUEAR": {
                if (partes.length == 2) {
                    String idWS = partes[1].trim();
                    String actual = estaRegando(idWS) ? "R" : "D";
                    // esvalido = actualizarEstado(idWS, "FUERA_DE_SERVICIO");
                    esvalido = cambiarEstado(idWS, "FUERA_DE_SERVICIO", "CENTRAL");
                    String res = esvalido ? "<ACK>" : "<NACK>";
                    return res + "#" + actual;
                }
                break;
            }
            case "ACTIVAR": {
                // Activar a mano (consola o API): levanta un bloqueo de Central
                if (partes.length == 2) {
                    esvalido = cambiarEstado(partes[1].trim(), "DISPONIBLE", "CENTRAL");
                }
                break;
            }
            case "FIN_FUGA": {
                // Automático: si estaba bloqueada o revocada antes de la fuga, vuelve a eso
                if (partes.length == 2) {
                    esvalido = cambiarEstado(partes[1].trim(), "DISPONIBLE", null);
                }
                break;
            }
            case "AUTH": {
                // AUTH#id#token (automático: arranque o reconexión) o AUTH#id#token#MANUAL (opción 3 del Monitor)
                if (partes.length == 3 || partes.length == 4) {
                    String idWS = partes[1].trim();
                    String token = partes[2].trim();
                    boolean manual = partes.length == 4 && "MANUAL".equals(partes[3].trim());
                    return autenticarConToken(idWS, token, manual);
                }
                return "<NACK>#FORMATO";
            }

            default: {
                esvalido = false;
                break;
            }
        }

        if (esvalido) {
            return "<ACK>";
        } else {
            return "<NACK>";
        }
    }

    public synchronized List<String> obtenerIdsEstaciones() {
        List<String> ids = new ArrayList<>();
        String com = "SELECT idWS FROM estaciones";
        try (PreparedStatement pstmt = conexionBBDD.prepareStatement(com);
             ResultSet rs = pstmt.executeQuery()) {
            while (rs.next()) {
                ids.add(rs.getString("idWS"));
            }
        } catch (SQLException e) {
            System.out.println("ERROR al obtener IDs de estaciones: " + e.getMessage());
        }
        return ids;
    }

    public synchronized boolean añadirDatos(String idWS, String estado, String ubicacion) {
        String com = "INSERT OR REPLACE INTO estaciones (idWS, estado, ubicacion, idFO, duracion, fecha_inicio) "
                + "VALUES (?, ?, ?, NULL, 0, NULL)";
        try (PreparedStatement pstmt = conexionBBDD.prepareStatement(com)) {
            pstmt.setString(1, idWS);
            pstmt.setString(2, estado);
            pstmt.setString(3, ubicacion);
            int filasAfectadas = pstmt.executeUpdate();
            return filasAfectadas > 0;
        } catch (SQLException e) {
            System.out.println("Error al cargar los datos: " + e.getMessage());
            return false;
        }
    }
    /*
    public synchronized boolean actualizarEstado(String idWS, String estado) {
        String com = "UPDATE estaciones SET estado = ?, "
                + "idFO = CASE WHEN ? IN ('DISPONIBLE', 'DESCONECTADA', 'FUERA_DE_SERVICIO', 'FUERA DE SERVICIO', 'FUGA') THEN NULL ELSE idFO END, "
                + "duracion = CASE WHEN ? IN ('DISPONIBLE', 'DESCONECTADA', 'FUERA_DE_SERVICIO', 'FUERA DE SERVICIO', 'FUGA') THEN 0 ELSE duracion END "
                + "WHERE idWS = ?";
        try (PreparedStatement pstmt = conexionBBDD.prepareStatement(com)) {
            pstmt.setString(1, estado);
            pstmt.setString(2, estado);
            pstmt.setString(3, estado);
            pstmt.setString(4, idWS);
            int filasAfectadas = pstmt.executeUpdate();
            return filasAfectadas > 0;
        } catch (SQLException e) {
            System.out.println("Error al actualizar el estado: " + e.getMessage());
            return false;
        }
    }
    */

    private static final String FS = "FUERA_DE_SERVICIO";

    /**
     * Punto único de cambio de estado (D9).
     *
     * Las causas de FUERA_DE_SERVICIO se guardan cada una en su columna y no se pisan entre sí:
     *   bloqueo_central  lo pone y lo quita Central a mano (BLOQUEAR / ACTIVAR)
     *   revocada         lo pone REVOCAR y solo lo quita una re-autenticación MANUAL desde el Monitor
     *   alerta_clima     lo ponen y quitan las alertas de WM_W (pendiente_parada si llegó durante un riego)
     * Cuando la WS debería estar DISPONIBLE, se mira en ese orden: si alguna causa sigue activa queda
     * FUERA_DE_SERVICIO con motivo_fs = CENTRAL, REVOCADA o CLIMA. motivo_fs es solo lo que se enseña.
     *
     * Llamadas:
     *   (id, FUERA_DE_SERVICIO, CENTRAL | REVOCADA | CLIMA)  activa esa causa
     *   (id, DISPONIBLE, CENTRAL)   ACTIVAR a mano: quita el bloqueo de Central
     *   (id, DISPONIBLE, CLIMA)     fin de la alerta de clima
     *   (id, DISPONIBLE, AUTH)      la WS se ha autenticado (si estaba regando o en fuga, sigue igual)
     *   (id, DISPONIBLE, null)      fin de riego o de fuga
     *   (id, DESCONECTADA | FUGA, null)
     * Quitar una causa nunca saca a la WS de REGANDO, FUGA o DESCONECTADA: eso solo lo hacen los hechos reales.
     */
    public synchronized boolean cambiarEstado(String idWS, String nuevo, String motivo) {
        String actual;
        try (PreparedStatement ps = conexionBBDD.prepareStatement("SELECT estado FROM estaciones WHERE idWS = ?")) {
            ps.setString(1, idWS);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return false;
                actual = rs.getString("estado");
            }
        } catch (SQLException e) {
            System.out.println("ERROR en cambiarEstado: " + e.getMessage());
            return false;
        }
        boolean regando = "REGANDO".equals(actual);
        boolean fueraDeServicio = FS.equals(actual);

        if (FS.equals(nuevo)) {
            if ("CLIMA".equals(motivo)) {
                actualizar("UPDATE estaciones SET alerta_clima = 1 WHERE idWS = ?", idWS);
                if (regando) {
                    // #23: no se corta el riego; se aplicará al terminar
                    return actualizar("UPDATE estaciones SET pendiente_parada = 1 WHERE idWS = ?", idWS);
                }
            } else if ("REVOCADA".equals(motivo)) {
                actualizar("UPDATE estaciones SET revocada = 1 WHERE idWS = ?", idWS);
            } else {
                actualizar("UPDATE estaciones SET bloqueo_central = 1 WHERE idWS = ?", idWS);
            }
            if ("DESCONECTADA".equals(actual) || "FUGA".equals(actual)) {
                return true;   // queda apuntado; se aplicará cuando la WS vuelva a estar operativa
            }
            return aplicar(idWS, regando);
        }

        if ("DISPONIBLE".equals(nuevo)) {
            if ("CENTRAL".equals(motivo)) {
                actualizar("UPDATE estaciones SET bloqueo_central = 0 WHERE idWS = ?", idWS);
                return !fueraDeServicio || aplicar(idWS, false);
            }
            if ("CLIMA".equals(motivo)) {
                actualizar("UPDATE estaciones SET alerta_clima = 0, pendiente_parada = 0 WHERE idWS = ?", idWS);
                return !fueraDeServicio || aplicar(idWS, false);
            }
            if ("AUTH".equals(motivo) && (regando || "FUGA".equals(actual))) {
                return true;   // reconexión durante un riego o una fuga: el estado real no cambia
            }
            return aplicar(idWS, regando);   // fin de riego, fin de fuga o autenticación
        }

        // DESCONECTADA, FUGA (o cualquier otro estado real): se pone tal cual; las causas de FS se conservan
        if (regando && !"REGANDO".equals(nuevo)) {
            cerrarRiego(idWS);
        }
        String sql = "UPDATE estaciones SET estado = ?, pendiente_parada = 0, idFO = NULL, duracion = 0, fecha_inicio = NULL WHERE idWS = ?";
        try (PreparedStatement up = conexionBBDD.prepareStatement(sql)) {
            up.setString(1, nuevo);
            up.setString(2, idWS);
            return up.executeUpdate() > 0;
        } catch (SQLException e) {
            System.out.println("ERROR en cambiarEstado: " + e.getMessage());
            return false;
        }
    }

    /**
     * La WS debería estar DISPONIBLE: la deja así o FUERA_DE_SERVICIO por la primera causa activa
     * (CENTRAL, después REVOCADA, después CLIMA). Si venía de un riego, lo cierra.
     */
    private boolean aplicar(String idWS, boolean veniaDeRiego) {
        String motivo = null;
        String sel = "SELECT bloqueo_central, revocada, alerta_clima, pendiente_parada FROM estaciones WHERE idWS = ?";
        try (PreparedStatement ps = conexionBBDD.prepareStatement(sel)) {
            ps.setString(1, idWS);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return false;
                if (rs.getInt("bloqueo_central") == 1) motivo = "CENTRAL";
                else if (rs.getInt("revocada") == 1) motivo = "REVOCADA";
                else if (rs.getInt("alerta_clima") == 1 || rs.getInt("pendiente_parada") == 1) motivo = "CLIMA";
            }
        } catch (SQLException e) {
            System.out.println("ERROR al leer las causas de FS: " + e.getMessage());
            return false;
        }
        if (veniaDeRiego) {
            cerrarRiego(idWS);
        }
        String sql = "UPDATE estaciones SET estado = ?, motivo_fs = ?, pendiente_parada = 0, "
                   + "idFO = NULL, duracion = 0, fecha_inicio = NULL WHERE idWS = ?";
        try (PreparedStatement up = conexionBBDD.prepareStatement(sql)) {
            up.setString(1, motivo == null ? "DISPONIBLE" : FS);
            up.setString(2, motivo);
            up.setString(3, idWS);
            return up.executeUpdate() > 0;
        } catch (SQLException e) {
            System.out.println("ERROR al aplicar el estado: " + e.getMessage());
            return false;
        }
    }

    private void cerrarRiego(String idWS) {
        try (PreparedStatement ps = conexionBBDD.prepareStatement(
                "UPDATE riegos SET fin = datetime('now', 'localtime'), estado = 'FINALIZADO' WHERE idWS = ? AND estado = 'REGANDO'")) {
            ps.setString(1, idWS);
            ps.executeUpdate();
        } catch (SQLException e) {
            System.out.println("ERROR al cerrar el riego: " + e.getMessage());
        }
    }

    // ------------------------------------------------------------------ Claves AES (#16, #19, #20)

    /** Clave AES de la WS (Base64) o null si no está autenticada o se le revocó. */
    public synchronized String obtenerClaveAES(String idWS) {
        return leerCampo(idWS, "clave_aes");
    }

    public synchronized boolean existeEstacion(String idWS) {
        return idWS != null && leerCampo(idWS, "idWS") != null;
    }

    /** D7: borra la clave y deja la WS FUERA_DE_SERVICIO (REVOCADA). Quien la llama ya ha parado el riego. */
    public synchronized boolean revocarClave(String idWS) {
        if (!existeEstacion(idWS)) return false;
        actualizar("UPDATE estaciones SET clave_aes = NULL WHERE idWS = ?", idWS);
        return cambiarEstado(idWS, FS, "REVOCADA");
    }

    // ------------------------------------------------------------------ Alertas de clima (#23)

    /**
     * Llega una alerta de clima para la WS. Devuelve lo que ha pasado:
     *   NO_EXISTE          la WS no está registrada
     *   FUERA_DE_SERVICIO  estaba disponible y pasa a FS (CLIMA)
     *   PENDIENTE          estaba regando: termina el riego y después pasará a FS (CLIMA)
     *   SIN_CAMBIO         ya estaba fuera de servicio, en fuga o desconectada; la alerta queda apuntada
     */
    public synchronized String aplicarAlertaClima(String idWS) {
        String antes = leerCampo(idWS, "estado");
        if (antes == null) return "NO_EXISTE";
        cambiarEstado(idWS, FS, "CLIMA");
        if ("REGANDO".equals(antes)) return "PENDIENTE";
        if ("DISPONIBLE".equals(antes)) return FS;
        return "SIN_CAMBIO";
    }

    /**
     * Se cancela la alerta de clima. Devuelve NO_EXISTE, DISPONIBLE (se ha reactivado) o SIN_CAMBIO
     * (no estaba fuera de servicio solo por el clima: por ejemplo, bloqueada a mano o revocada).
     */
    public synchronized String cancelarAlertaClima(String idWS) {
        String antes = leerCampo(idWS, "estado");
        if (antes == null) return "NO_EXISTE";
        cambiarEstado(idWS, "DISPONIBLE", "CLIMA");
        return (FS.equals(antes) && "DISPONIBLE".equals(leerCampo(idWS, "estado"))) ? "DISPONIBLE" : "SIN_CAMBIO";
    }

    /** Motivo por el que la WS está fuera de servicio (CENTRAL, CLIMA, REVOCADA) o null. */
    public synchronized String obtenerMotivoFS(String idWS) {
        return FS.equals(leerCampo(idWS, "estado")) ? leerCampo(idWS, "motivo_fs") : null;
    }

    /** columna es siempre un literal del código, nunca texto de fuera. */
    private String leerCampo(String idWS, String columna) {
        try (PreparedStatement ps = conexionBBDD.prepareStatement("SELECT " + columna + " FROM estaciones WHERE idWS = ?")) {
            ps.setString(1, idWS);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        } catch (SQLException e) {
            System.out.println("ERROR al leer " + columna + ": " + e.getMessage());
            return null;
        }
    }

    private boolean actualizar(String sql, String idWS) {
        try (PreparedStatement ps = conexionBBDD.prepareStatement(sql)) {
            ps.setString(1, idWS);
            return ps.executeUpdate() > 0;
        } catch (SQLException e) {
            System.out.println("ERROR al actualizar: " + e.getMessage());
            return false;
        }
    }

    /**
     * Datos de las estaciones para la API: {idWS, estado, ubicacion, idFO, ciudad, motivo_fs,
     * alerta_clima, pendiente_parada, tieneClave, tieneToken, tokenExpira}. obtenerEstaciones() se queda
     * como está porque su formato lo usa el protocolo con el FO.
     * B3/B5: f[9] = "1"/"0" (hay token emitido: cred_hash no es NULL; nunca se da el hash) y
     * f[10] = cred_expira (epoch ms) como texto, o null si no caduca.
     */
    public synchronized List<String[]> obtenerDetalleEstaciones() {
        List<String[]> filas = new ArrayList<>();
        String sql = "SELECT idWS, estado, ubicacion, idFO, ciudad, motivo_fs, alerta_clima, pendiente_parada, "
                   + "clave_aes IS NOT NULL AS tiene_clave, cred_hash IS NOT NULL AS tiene_token, cred_expira "
                   + "FROM estaciones ORDER BY idWS";
        try (PreparedStatement ps = conexionBBDD.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                filas.add(new String[] {
                    rs.getString("idWS"), rs.getString("estado"), rs.getString("ubicacion"), rs.getString("idFO"),
                    rs.getString("ciudad"), FS.equals(rs.getString("estado")) ? rs.getString("motivo_fs") : null,
                    rs.getInt("alerta_clima") == 1 ? "1" : "0", rs.getInt("pendiente_parada") == 1 ? "1" : "0",
                    rs.getInt("tiene_clave") == 1 ? "1" : "0",
                    rs.getInt("tiene_token") == 1 ? "1" : "0", rs.getString("cred_expira")
                });
            }
        } catch (SQLException e) {
            System.out.println("ERROR al obtener el detalle de estaciones: " + e.getMessage());
        }
        return filas;
    }

    public synchronized boolean estaDisponible(String idWS) {
        String com = "SELECT estado FROM estaciones WHERE idWS = ?";
        try (PreparedStatement pstmt = conexionBBDD.prepareStatement(com)) {
            pstmt.setString(1, idWS);
            try (ResultSet rs = pstmt.executeQuery()) {
                if (rs.next()) {
                    String estado = rs.getString("estado");
                    return estado != null && "DISPONIBLE".equals(estado.toUpperCase());
                }
            }
        } catch (SQLException e) {
            System.out.println("Error al verificar disponibilidad: " + e.getMessage());
        }
        return false;
    }

    public synchronized boolean estaRegando(String idWS) {
        String com = "SELECT estado FROM estaciones WHERE idWS = ?";
        try (PreparedStatement pstmt = conexionBBDD.prepareStatement(com)) {
            pstmt.setString(1, idWS);
            try (ResultSet rs = pstmt.executeQuery()) {
                if (rs.next()) {
                    String estado = rs.getString("estado");
                    return estado != null && "REGANDO".equals(estado.toUpperCase());
                }
            }
        } catch (SQLException e) {
            System.out.println("ERROR al verificar si estaba regando: " + e.getMessage());
        }
        return false;
    }

    public synchronized String obtenerOperario(String idWS) {
        String com = "SELECT idFO FROM estaciones WHERE idWS = ?";
        try (PreparedStatement pstmt = conexionBBDD.prepareStatement(com)) {
            pstmt.setString(1, idWS);
            try (ResultSet rs = pstmt.executeQuery()) {
                if (rs.next()) {
                    return rs.getString("idFO");
                }
            }
        } catch (SQLException e) {
            System.out.println("ERROR al obtener el operario: " + e.getMessage());
        }
        return null;
    }

    public synchronized boolean autorizarRiego(String idWS, String idFO, int duracion) {
        if (estaDisponible(idWS)) {
            String com = "UPDATE estaciones SET estado = 'REGANDO', idFO = ?, duracion = ?, "
                    + "fecha_inicio = datetime('now', 'localtime') WHERE idWS = ?";
            try (PreparedStatement pstmt = conexionBBDD.prepareStatement(com)) {
                pstmt.setString(1, idFO);
                pstmt.setInt(2, duracion);
                pstmt.setString(3, idWS);
                int filasAfectadas = pstmt.executeUpdate();
                if (filasAfectadas > 0) {
                    try (PreparedStatement ins = conexionBBDD.prepareStatement(
                            "INSERT INTO riegos (idWS, idFO, inicio, duracion, estado) VALUES (?, ?, datetime('now', 'localtime'), ?, 'REGANDO')")) {
                        ins.setString(1, idWS);
                        ins.setString(2, idFO);
                        ins.setInt(3, duracion);
                        ins.executeUpdate();
                    }
                }
                return filasAfectadas > 0;
            } catch (SQLException e) {
                System.out.println("ERROR al autorizar riego: " + e.getMessage());
            }
        }
        return false;
    }

    /**
     * Fin de un riego (temporizador, STOP del operario o del panel). Pasa por cambiarEstado para que,
     * si llegó una alerta de clima durante el riego, la WS quede FUERA_DE_SERVICIO (CLIMA).
     * Si no estaba regando no toca nada (antes ponía DISPONIBLE incluso a una WS bloqueada).
     */
    public synchronized boolean finalizarRiego(String idWS) {
        if (!estaRegando(idWS)) return false;
        return cambiarEstado(idWS, "DISPONIBLE", null);
    }

    public synchronized List<String> obtenerEstaciones() {
        List<String> estaciones = new ArrayList<>();
        String com = "SELECT idWS, estado, ubicacion, idFO FROM estaciones";
        try (PreparedStatement pstmt = conexionBBDD.prepareStatement(com)) {
            try (ResultSet rs = pstmt.executeQuery()) {
                while (rs.next()) {
                    String idWS = rs.getString("idWS");
                    String estado = rs.getString("estado");
                    String ubicacion = rs.getString("ubicacion");
                    String idFO = rs.getString("idFO");
                    estaciones.add(idWS + "#" + estado + "#" + ubicacion + "#" + (idFO != null ? idFO : "-"));
                }
            } catch (SQLException e) {
                System.out.println("ERROR al obtener estaciones: " + e.getMessage());
            }
        } catch (SQLException e) {
            System.out.println("ERROR al preparar la consulta: " + e.getMessage());
        }
        return estaciones;
    }

    public synchronized List<Map<String, Object>> obtenerOperarios() {
        List<Map<String, Object>> lista = new ArrayList<>();
        String sql = "SELECT idFO, nombre FROM operarios WHERE idFO NOT IN ('WEB_PANEL', 'CENTRAL') ORDER BY idFO";
        try (PreparedStatement ps = conexionBBDD.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Map<String, Object> mapa = new LinkedHashMap<>();
                mapa.put("idFO", rs.getString("idFO"));
                mapa.put("nombre", rs.getString("nombre"));
                lista.add(mapa);
            }
        } catch (SQLException e) {
            System.out.println("ERROR obtenerOperarios: " + e.getMessage());
        }
        return lista;
    }

    public synchronized List<Map<String, Object>> obtenerRiegosActivos() {
        List<Map<String, Object>> lista = new ArrayList<>();
        String sql = "SELECT id, idWS, idFO, inicio, duracion, estado FROM riegos WHERE estado = 'REGANDO'";
        try (PreparedStatement ps = conexionBBDD.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Map<String, Object> mapa = new LinkedHashMap<>();
                mapa.put("id", rs.getInt("id"));
                mapa.put("idWS", rs.getString("idWS"));
                mapa.put("idFO", rs.getString("idFO"));
                mapa.put("inicio", rs.getString("inicio"));
                mapa.put("duracion", rs.getInt("duracion"));
                mapa.put("estado", rs.getString("estado"));
                lista.add(mapa);
            }
        } catch (SQLException e) {
            System.out.println("ERROR obtenerRiegosActivos: " + e.getMessage());
        }
        return lista;
    }

    public synchronized List<Map<String, Object>> obtenerAuditoria(int limit) {
        List<Map<String, Object>> lista = new ArrayList<>();
        String sql = "SELECT id, timestamp, actor, origen_ip, accion, detalle, resultado FROM auditoria ORDER BY id DESC LIMIT ?";
        try (PreparedStatement ps = conexionBBDD.prepareStatement(sql)) {
            ps.setInt(1, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Map<String, Object> mapa = new LinkedHashMap<>();
                    mapa.put("id", rs.getInt("id"));
                    mapa.put("timestamp", rs.getString("timestamp"));
                    mapa.put("origen_ip", rs.getString("origen_ip"));
                    mapa.put("accion", rs.getString("accion"));
                    mapa.put("detalle", rs.getString("detalle"));
                    mapa.put("actor", rs.getString("actor"));
                    mapa.put("resultado", rs.getString("resultado"));
                    lista.add(mapa);
                }
            }
        } catch (SQLException e) {
            System.out.println("ERROR obtenerAuditoria: " + e.getMessage());
        }
        return lista;
    }

    /**
     * AUTH (#16). manual = viene de la opción 3 del Monitor. Una WS revocada solo vuelve con un AUTH manual
     * (D7): si el Monitor se reconecta solo, se le responde <NACK>#REVOCADA y no se le da clave.
     * B3: un token correcto pero caducado (ahora > cred_expira) responde <NACK>#TOKEN_CADUCADO; el Monitor
     * lo renueva en el Registry (POST /registry/ws/{id}/token) y repite el AUTH. NULL = no caduca.
     */
    public synchronized String autenticarConToken(String idWS, String token, boolean manual) {
        String sql = "SELECT cred_hash, revocada, cred_expira FROM estaciones WHERE idWS = ?";
        try (PreparedStatement ps = conexionBBDD.prepareStatement(sql)) {
            ps.setString(1, idWS);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return "<NACK>#NO_REGISTRADA";
                }
                String credHash = rs.getString("cred_hash");
                if (!CredencialUtil.coincide(token, credHash)) {
                    return "<NACK>#CRED_INVALIDA";
                }
                // Se mira después del hash: solo a quien demuestra tener el token se le dice que ha caducado
                long expira = rs.getLong("cred_expira");
                if (!rs.wasNull() && CredencialUtil.caducado(expira)) {
                    return "<NACK>#TOKEN_CADUCADO";
                }
                if (rs.getInt("revocada") == 1 && !manual) {
                    return "<NACK>#REVOCADA";
                }
            }
            // Clave AES-256 nueva en cada autenticación (D5); la anterior deja de valer
            String claveAes = CryptoUtil.generarClave();

            String upd = "UPDATE estaciones SET clave_aes = ?, revocada = 0 WHERE idWS = ?";
            try (PreparedStatement up = conexionBBDD.prepareStatement(upd)) {
                up.setString(1, claveAes);
                up.setString(2, idWS);
                up.executeUpdate();
            }
            // Levanta la revocación (si era manual), pero no un bloqueo de Central ni una alerta de clima
            cambiarEstado(idWS, "DISPONIBLE", "AUTH");
            return "<ACK>#" + claveAes;
        } catch (Exception e) {
            System.out.println("Error en autenticarConToken: " + e.getMessage());
            return "<NACK>#ERROR_INTERNO";
        }
    }
}
