import java.net.DatagramSocket;
import java.net.InetAddress;

/**
 * Utilidades de red compartidas por los módulos (#5).
 * Sirve para saber la IP de origen de quien envía por Kafka, que la auditoría necesita
 * ("quién y desde dónde"). Kafka no la da, así que cada emisor la pone en la cabecera "ip".
 */
public class RedUtil {

    /** Nombre de la cabecera Kafka donde viaja la IP del emisor. */
    public static final String CABECERA_IP = "ip";

    /**
     * IP de este equipo, vista desde la red por la que llegamos a hostDestino (p. ej. el broker Kafka).
     * 1) Si existe la variable de entorno IP_LOCAL, se usa esa (en Docker, la IP real del PC anfitrión).
     * 2) Si no, se pregunta al sistema operativo qué interfaz usaría para llegar a hostDestino.
     * 3) Si todo falla, la IP del nombre del equipo, o "desconocida".
     */
    public static String ipLocal(String hostDestino) {
        String env = System.getenv("IP_LOCAL");
        if (env != null && !env.isBlank()) {
            return env.trim();
        }
        // "Conectar" un socket UDP no envía ningún paquete: solo hace que el SO elija la interfaz de salida
        try (DatagramSocket s = new DatagramSocket()) {
            s.connect(InetAddress.getByName(hostDestino), 9);
            String ip = s.getLocalAddress().getHostAddress();
            if (!"0.0.0.0".equals(ip)) {
                return ip;
            }
        } catch (Exception ignored) {}
        try {
            return InetAddress.getLocalHost().getHostAddress();
        } catch (Exception e) {
            return "desconocida";
        }
    }
}
