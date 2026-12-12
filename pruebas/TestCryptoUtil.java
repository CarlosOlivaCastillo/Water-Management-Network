import java.util.Base64;

public class TestCryptoUtil {
    public static void main(String[] args) throws Exception {
        String clave = CryptoUtil.generarClave();
        String original = "FUGA#WS_01";

        // Test 1: ida y vuelta + IV distinto en cada cifrado
        String enc1 = CryptoUtil.cifrar(clave, original);
        String enc2 = CryptoUtil.cifrar(clave, original);
        if (!enc1.startsWith("ENC#") || enc1.equals(enc2)) {
            throw new AssertionError("Fallo formato ENC# o IV repetido");
        }
        String dec = CryptoUtil.descifrar(clave, enc1);
        if (!original.equals(dec)) {
            throw new AssertionError("Ida y vuelta fallida: " + dec);
        }
        System.out.println("[OK] Test 1 (ida y vuelta + IV aleatorio): " + enc1);

        // Test 2: modificar 1 byte debe hacer fallar el descifrado (tag GCM)
        byte[] raw = Base64.getDecoder().decode(enc1.substring("ENC#".length()));
        raw[raw.length - 1] ^= 0x01; // altera 1 bit del último byte
        String manipulado = "ENC#" + Base64.getEncoder().encodeToString(raw);
        try {
            CryptoUtil.descifrar(clave, manipulado);
            throw new AssertionError("ERROR: debería haber fallado al modificar 1 byte");
        } catch (Exception e) {
            System.out.println("[OK] Test 2 (alteración de 1 byte detectada): " + e.getClass().getSimpleName());
        }
    }
}