/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.server.security.jwt;

import io.jsonwebtoken.JwtParser;
import io.jsonwebtoken.UnsupportedJwtException;
import io.jsonwebtoken.security.Keys;
import io.jsonwebtoken.security.SecurityException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.util.Arrays;
import java.util.Base64;

import static io.trino.server.security.jwt.JwtUtil.newJwtBuilder;
import static io.trino.server.security.jwt.JwtUtil.newJwtParserBuilder;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestFileSigningKeyLocator
{
    @Test
    public void testJwksFileAndHotReload(@TempDir Path directory)
            throws Exception
    {
        KeyPair keyPair1 = generateEcKeyPair();
        KeyPair keyPair2 = generateEcKeyPair();
        Path jwksFile = directory.resolve("jwks.json");
        Files.writeString(jwksFile, jwksJson("kid-1", (ECPublicKey) keyPair1.getPublic()));

        FileSigningKeyLocator locator = new FileSigningKeyLocator(jwksFile.toString());
        JwtParser parser = newJwtParserBuilder().keyLocator(locator).build();

        String token1 = newJwtBuilder()
                .header().keyId("kid-1").and()
                .subject("tenant.jwt_0123456789abcdef0123456789abcdef")
                .signWith(keyPair1.getPrivate())
                .compact();
        assertThat(parser.parseSignedClaims(token1).getPayload().getSubject())
                .isEqualTo("tenant.jwt_0123456789abcdef0123456789abcdef");

        // Unknown kid fails closed before rotation
        String token2 = newJwtBuilder()
                .header().keyId("kid-2").and()
                .subject("tenant.jwt_fedcba9876543210fedcba9876543210")
                .signWith(keyPair2.getPrivate())
                .compact();
        assertThatThrownBy(() -> parser.parseSignedClaims(token2))
                .isInstanceOf(SecurityException.class);

        // Rotate JWKS file to kid-2: locator reloads without restart
        Files.writeString(jwksFile, jwksJson("kid-2", (ECPublicKey) keyPair2.getPublic()));
        assertThat(parser.parseSignedClaims(token2).getPayload().getSubject())
                .isEqualTo("tenant.jwt_fedcba9876543210fedcba9876543210");
        assertThatThrownBy(() -> parser.parseSignedClaims(token1))
                .isInstanceOf(SecurityException.class);

        // Missing kid and HMAC algorithm confusion are both rejected
        String missingKid = newJwtBuilder()
                .subject("tenant.jwt_0123456789abcdef0123456789abcdef")
                .signWith(keyPair2.getPrivate())
                .compact();
        assertThatThrownBy(() -> parser.parseSignedClaims(missingKid))
                .isInstanceOf(SecurityException.class);

        String hmacToken = newJwtBuilder()
                .header().keyId("kid-2").and()
                .subject("tenant.jwt_0123456789abcdef0123456789abcdef")
                .signWith(Keys.hmacShaKeyFor("synthetic-hmac-key-for-tests-0123456789abcdef".getBytes(UTF_8)))
                .compact();
        assertThatThrownBy(() -> parser.parseSignedClaims(hmacToken))
                .isInstanceOf(UnsupportedJwtException.class);
    }

    private static KeyPair generateEcKeyPair()
            throws Exception
    {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        return generator.generateKeyPair();
    }

    private static String jwksJson(String kid, ECPublicKey key)
    {
        String x = base64UrlUnsigned(key.getW().getAffineX(), 32);
        String y = base64UrlUnsigned(key.getW().getAffineY(), 32);
        return """
               {
                 "keys": [
                   {
                     "kty": "EC",
                     "crv": "P-256",
                     "alg": "ES256",
                     "use": "sig",
                     "kid": "%s",
                     "x": "%s",
                     "y": "%s"
                   }
                 ]
               }
               """.formatted(kid, x, y);
    }

    private static String base64UrlUnsigned(BigInteger value, int length)
    {
        byte[] raw = value.toByteArray();
        byte[] out = new byte[length];
        if (raw.length > length) {
            System.arraycopy(raw, raw.length - length, out, 0, length);
        }
        else {
            System.arraycopy(raw, 0, out, length - raw.length, raw.length);
        }
        if (raw.length < length) {
            Arrays.fill(out, 0, length - raw.length, (byte) 0);
        }
        return Base64.getUrlEncoder().withoutPadding().encodeToString(out);
    }
}
