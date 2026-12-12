import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;

public class CryptoUtil {

    public static final String PREFIJO = "ENC#";
    private static final String ALGORITMO = "AES/GCM/NoPadding";
    private static final int TAM_CLAVE = 256; // En bits, imposible romper con fuerza bruta
    private static final int TAM_IV_BYTES = 12; 
    private static final int TAM_TAG = 128; // En bits
    private static final SecureRandom RANDOM = new SecureRandom(); // Random es predecible

    // Genera una clave AES-256 codificada en Base64.
    public static String generarClave() throws GeneralSecurityException {
        KeyGenerator kg = KeyGenerator.getInstance("AES");
        kg.init(TAM_CLAVE, RANDOM);
        SecretKey key = kg.generateKey();
        return Base64.getEncoder().encodeToString(key.getEncoded());
    }

    // Cifra el texto con IV aleatorio de 12 bytes. ENC#<base64(iv||ciphertext+tag)>
    public static String cifrar(String claveBase64, String texto) throws GeneralSecurityException {
        byte[] iv = new byte[TAM_IV_BYTES];
        RANDOM.nextBytes(iv);

        SecretKeySpec keySpec = new SecretKeySpec(Base64.getDecoder().decode(claveBase64), "AES");
        Cipher cipher = Cipher.getInstance(ALGORITMO);
        cipher.init(Cipher.ENCRYPT_MODE, keySpec, new GCMParameterSpec(TAM_TAG, iv));

        byte[] cifrado = cipher.doFinal(texto.getBytes(StandardCharsets.UTF_8));
        byte[] combinado = new byte[iv.length + cifrado.length];
        System.arraycopy(iv, 0, combinado, 0, iv.length);
        System.arraycopy(cifrado, 0, combinado, iv.length, cifrado.length);

        return PREFIJO + Base64.getEncoder().encodeToString(combinado);
    }

    // Descifra un mensaje ENC#<base64(iv||ciphertext+tag)>.
    public static String descifrar(String claveBase64, String mensaje) throws GeneralSecurityException {
        if (mensaje == null || !mensaje.startsWith(PREFIJO)) {
            throw new IllegalArgumentException("Formato inválido: falta prefijo " + PREFIJO);
        }
        byte[] combinado = Base64.getDecoder().decode(mensaje.substring(PREFIJO.length()));
        if (combinado.length <= TAM_IV_BYTES) {
            throw new IllegalArgumentException("Mensaje cifrado demasiado corto");
        }
        byte[] iv = Arrays.copyOfRange(combinado, 0, TAM_IV_BYTES);
        byte[] cifrado = Arrays.copyOfRange(combinado, TAM_IV_BYTES, combinado.length);

        SecretKeySpec keySpec = new SecretKeySpec(Base64.getDecoder().decode(claveBase64), "AES");
        Cipher cipher = Cipher.getInstance(ALGORITMO);
        cipher.init(Cipher.DECRYPT_MODE, keySpec, new GCMParameterSpec(TAM_TAG, iv));

        byte[] plano = cipher.doFinal(cifrado);
        return new String(plano, StandardCharsets.UTF_8);
    }

    public static boolean esCifrado(String mensaje) {
        return mensaje != null && mensaje.startsWith(PREFIJO);
    }
}