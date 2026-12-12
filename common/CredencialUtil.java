import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Base64;

/**
 * Credenciales de las estaciones (decisión D3, #12).
 *
 * - WM_Registry genera el token en el alta y guarda SOLO su hash.
 * - WM_Central (#16) recibe AUTH#id#token, calcula hash(token) y lo compara con el guardado.
 * Los dos usan esta misma clase, así el hash se calcula exactamente igual en ambos lados.
 */
public class CredencialUtil {

    private static final SecureRandom ALEATORIO = new SecureRandom();

    /** Token aleatorio de 32 bytes (256 bits) en Base64 apto para URL, sin relleno '='. */
    public static String generarToken() {
        byte[] bytes = new byte[32];
        ALEATORIO.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    /** Hash SHA-256 del token, en hexadecimal (64 caracteres). Es lo único que se guarda en la BD. */
    public static String hash(String token) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(token.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(64);
            for (byte b : digest) {
                hex.append(String.format("%02x", b));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 no disponible en esta JVM", e);   // no pasa en Java 17
        }
    }

    /** Compara en tiempo constante (no da pistas por lo que tarda en fallar). */
    public static boolean coincide(String token, String hashGuardado) {
        if (token == null || hashGuardado == null) return false;
        return MessageDigest.isEqual(hash(token).getBytes(StandardCharsets.UTF_8),
                                     hashGuardado.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * B4: compara dos secretos en claro (p. ej. la clave de alta X-Api-Key) en tiempo constante.
     * Se comparan sus SHA-256, que siempre miden lo mismo: así tampoco se filtra la longitud del secreto.
     */
    public static boolean secretosIguales(String recibido, String esperado) {
        if (recibido == null || esperado == null) return false;
        return MessageDigest.isEqual(hash(recibido).getBytes(StandardCharsets.UTF_8),
                                     hash(esperado).getBytes(StandardCharsets.UTF_8));
    }

    /** B3: true si el token tiene caducidad (epoch ms) y ya ha pasado. null = no caduca. */
    public static boolean caducado(Long expiraMs) {
        return expiraMs != null && System.currentTimeMillis() > expiraMs;
    }
}
