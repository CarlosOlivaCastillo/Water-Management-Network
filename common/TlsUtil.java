import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.InputStream;
import java.security.KeyStore;

/**
 * TLS de la práctica (decisión D4, #15): un certificado autofirmado generado con certs/generar.sh.
 *
 * - El SERVIDOR (Registry; Central en la #16) usa el keystore: clave privada + certificado.
 * - El CLIENTE (Monitor) usa el truststore: solo el certificado, para saber de quién fiarse.
 *   La verificación NO se desactiva: si el certificado no es el nuestro, o no vale para ese
 *   nombre/IP, la conexión falla.
 *
 * Rutas y contraseñas por variables de entorno (con valores por defecto para desarrollo):
 *   KEYSTORE   (certs/wm-keystore.p12)    KEYSTORE_PASS
 *   TRUSTSTORE (certs/wm-truststore.p12)  TRUSTSTORE_PASS
 */
public class TlsUtil {

    private static final String CLAVE_POR_DEFECTO = "watermanagement";

    /** Contexto para un servidor: HttpsServer (Registry) o SSLServerSocket (Central). */
    public static SSLContext contextoServidor() throws Exception {
        char[] clave = env("KEYSTORE_PASS", CLAVE_POR_DEFECTO).toCharArray();
        KeyStore ks = cargar(env("KEYSTORE", "certs/wm-keystore.p12"), clave);
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, clave);
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(kmf.getKeyManagers(), null, null);
        return ctx;
    }

    /** Contexto para un cliente: solo se fía de los certificados que hay en nuestro truststore. */
    public static SSLContext contextoCliente() throws Exception {
        char[] clave = env("TRUSTSTORE_PASS", CLAVE_POR_DEFECTO).toCharArray();
        KeyStore ts = cargar(env("TRUSTSTORE", "certs/wm-truststore.p12"), clave);
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ts);
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(null, tmf.getTrustManagers(), null);
        return ctx;
    }

    private static KeyStore cargar(String ruta, char[] clave) throws Exception {
        if (!new File(ruta).isFile()) {
            throw new FileNotFoundException("No encuentro " + ruta + ". Genera los certificados con certs/generar.sh (o .ps1)");
        }
        KeyStore almacen = KeyStore.getInstance("PKCS12");
        try (InputStream in = new FileInputStream(ruta)) {
            almacen.load(in, clave);
        }
        return almacen;
    }

    private static String env(String nombre, String porDefecto) {
        String v = System.getenv(nombre);
        return (v == null || v.isBlank()) ? porDefecto : v;
    }
}
