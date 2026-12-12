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
                + "pendiente_parada INTEGER DEFAULT 0"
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
            String com = "UPDATE estaciones SET estado = 'DESCONECTADA', idFO = NULL, duracion = 0, fecha_inicio = NULL, pendiente_parada = 0";
            try (PreparedStatement pstmt = conexionBBDD.prepareStatement(com)) {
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
                return rs.next();
            }
        } catch (SQLException e) {
            System.out.println("ERROR al validar operario: " + e.getMessage());
            return false;
        }
    }

    public synchronized String procesarPeticion(String mensaje) {
        boolean esvalido = false;
        if (mensaje == null || mensaje.trim().isEmpty()) {
            return "<NACK>";
        }
        String[] partes = mensaje.split("#");
        String peticion = partes[0].trim();

        switch (peticion) {
            case "REGISTRO": {
                // REGISTRO#IDWS#UBICACION -> Autenticar que la WS esté registrada en la BD
                if (partes.length >= 2) {
                    String idWS = partes[1].trim();
                    String ubicacion = (partes.length >= 3) ? partes[2].trim() : "";
                    esvalido = autenticarYConectarEstacion(idWS, ubicacion);
                }
                break;
            }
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
            case "ACTIVAR":
            case "FIN_FUGA": {
                if (partes.length == 2) {
                    String idWS = partes[1].trim();
                    // esvalido = actualizarEstado(idWS, "DISPONIBLE");
                    esvalido = cambiarEstado(idWS, "DISPONIBLE", null);
                }
                break;
            }
            case "AUTH": {
                if(partes.length == 3) {
                    String idWS = partes[1].trim();
                    String token = partes[2].trim();
                    return autenticarConToken(idWS, token);
                }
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

    public synchronized boolean autenticarYConectarEstacion(String idWS, String ubicacion) {
        String sqlCheck = "SELECT ubicacion FROM estaciones WHERE idWS = ?";
        try (PreparedStatement psCheck = conexionBBDD.prepareStatement(sqlCheck)) {
            psCheck.setString(1, idWS);
            try (ResultSet rs = psCheck.executeQuery()) {
                if (!rs.next()) {
                    System.out.println("\n[CENTRAL - SEGURIDAD] Registro DENEGADO (<NACK>): La estación '" + idWS + "' NO está registrada en la base de datos.");
                    return false;
                }
            }
        } catch (SQLException e) {
            System.out.println("Error al autenticar estación: " + e.getMessage());
            return false;
        }

        // Si ya consta fuera de servicio, se queda así. Si no, DISPONIBLE; y cambiarEstado
        // la deja en FS (CLIMA) si hay una alerta de clima activa para ella (#23).
        if (FS.equals(leerCampo(idWS, "estado"))) return true;
        return cambiarEstado(idWS, "DISPONIBLE", null);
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
     * Punto único de cambio de estado (D9). Motivos de FUERA_DE_SERVICIO: CENTRAL, CLIMA, REVOCADA.
     *
     * Reglas del clima (#23):
     *  - Alerta (FS, CLIMA) con la WS regando: no se corta el riego; se apunta pendiente_parada.
     *  - Alerta sobre una WS ya fuera de servicio por otro motivo: se queda con su motivo.
     *  - Cualquier vuelta a DISPONIBLE (fin de riego, fin de fuga, reconexión) con alerta activa
     *    o parada pendiente acaba en FS (CLIMA).
     *  - Fin de alerta (DISPONIBLE, CLIMA): solo reactiva si el motivo era CLIMA.
     *  - Activar a mano con alerta activa: se quita el bloqueo manual, pero sigue fuera por CLIMA.
     */
    public synchronized boolean cambiarEstado(String idWS, String nuevo, String motivo) {
        String actual, motivoActual;
        boolean alerta, pendiente;
        String select = "SELECT estado, motivo_fs, alerta_clima, pendiente_parada FROM estaciones WHERE idWS = ?";
        try (PreparedStatement ps = conexionBBDD.prepareStatement(select)) {
            ps.setString(1, idWS);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return false;
                actual = rs.getString("estado");
                motivoActual = rs.getString("motivo_fs");
                alerta = rs.getInt("alerta_clima") == 1;
                pendiente = rs.getInt("pendiente_parada") == 1;
            }

            boolean porClima = "CLIMA".equals(motivo);

            if (FS.equals(nuevo) && porClima) {
                if ("REGANDO".equals(actual)) {
                    try (PreparedStatement up = conexionBBDD.prepareStatement("UPDATE estaciones SET pendiente_parada = 1 WHERE idWS = ?")) {
                        up.setString(1, idWS);
                        return up.executeUpdate() > 0;
                    }
                }
                if (FS.equals(actual) && motivoActual != null && !"CLIMA".equals(motivoActual)) {
                    return true;   // ya está fuera de servicio por CENTRAL o REVOCADA: no se pisa el motivo
                }
            }

            if ("DISPONIBLE".equals(nuevo)) {
                if (FS.equals(actual)) {
                    if (porClima) {
                        if (!"CLIMA".equals(motivoActual)) return false;      // bloqueada a mano: el clima no la reactiva
                    } else if (alerta) {
                        if ("CLIMA".equals(motivoActual)) return false;       // a mano no se salta una alerta de clima
                        nuevo = FS;
                        motivo = "CLIMA";
                    }
                } else if (alerta || pendiente) {
                    nuevo = FS;
                    motivo = "CLIMA";
                }
            }

            // Al salir de REGANDO se limpia el riego (operario, duración) y la parada pendiente
            String sqlUpd = "UPDATE estaciones SET estado = ?, motivo_fs = ?, pendiente_parada = 0, "
                          + "idFO = NULL, duracion = 0, fecha_inicio = NULL WHERE idWS = ?";
            try (PreparedStatement up = conexionBBDD.prepareStatement(sqlUpd)) {
                up.setString(1, nuevo);
                if (FS.equals(nuevo)) {
                    up.setString(2, motivo);
                } else if ("DISPONIBLE".equals(nuevo)) {
                    up.setNull(2, Types.VARCHAR);
                } else {
                    up.setString(2, motivoActual);
                }
                up.setString(3, idWS);
                return up.executeUpdate() > 0;
            }
        } catch (SQLException e) {
            System.out.println("ERROR en cambiarEstado: " + e.getMessage());
            return false;
        }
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
        actualizar("UPDATE estaciones SET alerta_clima = 1 WHERE idWS = ?", idWS);
        if ("REGANDO".equals(antes)) {
            cambiarEstado(idWS, FS, "CLIMA");
            return "PENDIENTE";
        }
        if ("DISPONIBLE".equals(antes)) {
            cambiarEstado(idWS, FS, "CLIMA");
            return FS;
        }
        return "SIN_CAMBIO";
    }

    /**
     * Se cancela la alerta de clima. Devuelve NO_EXISTE, DISPONIBLE (se ha reactivado) o SIN_CAMBIO
     * (no estaba fuera de servicio por el clima: por ejemplo, bloqueada a mano).
     */
    public synchronized String cancelarAlertaClima(String idWS) {
        String antes = leerCampo(idWS, "estado");
        if (antes == null) return "NO_EXISTE";
        actualizar("UPDATE estaciones SET alerta_clima = 0, pendiente_parada = 0 WHERE idWS = ?", idWS);
        if (FS.equals(antes) && cambiarEstado(idWS, "DISPONIBLE", "CLIMA")) {
            return "DISPONIBLE";
        }
        return "SIN_CAMBIO";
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
     * alerta_clima, pendiente_parada, tieneClave}. obtenerEstaciones() se queda como está porque
     * su formato lo usa el protocolo con el FO.
     */
    public synchronized List<String[]> obtenerDetalleEstaciones() {
        List<String[]> filas = new ArrayList<>();
        String sql = "SELECT idWS, estado, ubicacion, idFO, ciudad, motivo_fs, alerta_clima, pendiente_parada, "
                   + "clave_aes IS NOT NULL AS tiene_clave FROM estaciones ORDER BY idWS";
        try (PreparedStatement ps = conexionBBDD.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                filas.add(new String[] {
                    rs.getString("idWS"), rs.getString("estado"), rs.getString("ubicacion"), rs.getString("idFO"),
                    rs.getString("ciudad"), FS.equals(rs.getString("estado")) ? rs.getString("motivo_fs") : null,
                    rs.getInt("alerta_clima") == 1 ? "1" : "0", rs.getInt("pendiente_parada") == 1 ? "1" : "0",
                    rs.getInt("tiene_clave") == 1 ? "1" : "0"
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
        String sql = "SELECT idFO, nombre FROM operarios";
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
        String sql = "SELECT id, timestamp, origen_ip, accion, detalle FROM auditoria ORDER BY id DESC LIMIT ?";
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
                    lista.add(mapa);
                }
            }
        } catch (SQLException e) {
            System.out.println("ERROR obtenerAuditoria: " + e.getMessage());
        }
        return lista;
    }

    public synchronized String autenticarConToken(String idWS, String token) {
        String sql = "SELECT cred_hash FROM estaciones WHERE idWS = ?";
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
            }
            // Generar clave AES-256 única para esta WS
            javax.crypto.KeyGenerator kg = javax.crypto.KeyGenerator.getInstance("AES");
            kg.init(256);
            String claveAes = java.util.Base64.getEncoder().encodeToString(kg.generateKey().getEncoded());

            String upd = "UPDATE estaciones SET clave_aes = ?, idFO = NULL, duracion = 0, fecha_inicio = NULL WHERE idWS = ?";
            try (PreparedStatement up = conexionBBDD.prepareStatement(upd)) {
                up.setString(1, claveAes);
                up.setString(2, idWS);
                up.executeUpdate();
            }
            cambiarEstado(idWS, "DISPONIBLE", null);
            return "<ACK>#" + claveAes;
        } catch (Exception e) {
            System.out.println("Error en autenticarConToken: " + e.getMessage());
            return "<NACK>#ERROR_INTERNO";
        }
    }

        public synchronized String obtenerClaveAes(String idWS) {
        String sql = "SELECT clave_aes FROM estaciones WHERE idWS = ?";
        try (PreparedStatement ps = conexionBBDD.prepareStatement(sql)) {
            ps.setString(1, idWS);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString("clave_aes") : null;
            }
        } catch (SQLException e) {
            return null;
        }
    }

    public synchronized boolean revocarClave(String idWS) {
        String sql = "UPDATE estaciones SET clave_aes = NULL WHERE idWS = ?";
        try (PreparedStatement ps = conexionBBDD.prepareStatement(sql)) {
            ps.setString(1, idWS);
            if (ps.executeUpdate() == 0){
                return false;
            }
            return cambiarEstado(idWS, "FUERA_DE_SERVICIO", "REVOCADA");
        } catch (SQLException e) {
            System.out.println("Error al revocar clave: " + e.getMessage());
            return false;
        }
    }
}
