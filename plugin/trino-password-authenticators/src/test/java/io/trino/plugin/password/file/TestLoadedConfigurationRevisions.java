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
package io.trino.plugin.password.file;

import com.google.common.hash.Hashing;
import io.airlift.units.Duration;
import io.trino.spi.TrinoException;
import io.trino.spi.security.AccessDeniedException;
import io.trino.spi.security.AuthenticatedPasswordPrincipal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static com.google.common.io.BaseEncoding.base16;
import static io.trino.spi.security.AuthenticatedPasswordPrincipal.Backend.DUCKLAKE;
import static io.trino.spi.security.AuthenticatedPasswordPrincipal.Backend.HOGLAKE;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A controller that publishes credentials or groups to a coordinator needs to know when that exact
 * process answers with them. These components report the data they have loaded, which is not the
 * same as the data that is on disk.
 */
final class TestLoadedConfigurationRevisions
{
    // user_1 with password "user123", hashed so that the file is a realistic password file
    private static final String USER_LINE = "user_1:$2y$10$BqTb8hScP5DfcpmHo5PeyugxHz5Ky/qf3wrpD7SNm8sWuA3VlGqsa";
    private static final String OTHER_USER_LINE = "user_2:$2y$10$BqTb8hScP5DfcpmHo5PeyugxHz5Ky/qf3wrpD7SNm8sWuA3VlGqsa";
    private static final String ROTATED_USER_LINE = "user_1:1000:5b4240333032306164:f38d165fce8ce42f59d366139ef5d9e1ca1247f0e06e503ee1a611dd9ec40876bb5edb8409f5abe5504aab6628e70cfb3d3a18e99d70357d295002c3d0a308a0";

    @TempDir
    private Path temporaryDirectory;

    @Test
    void testPasswordFileRevisionIsTheFingerprintOfTheLoadedFile()
            throws IOException
    {
        File passwordFile = write("password.db", USER_LINE + "\n");

        FileAuthenticator authenticator = new FileAuthenticator(new FileConfig()
                .setPasswordFile(passwordFile)
                .setRefreshPeriod(new Duration(1, MILLISECONDS)));

        assertThat(authenticator.loadedRevision()).isEqualTo(fingerprint(USER_LINE + "\n"));
        assertThat(authenticator.createAuthenticatedPrincipal("user_1", "user123").getName()).isEqualTo("user_1");
    }

    @Test
    void testPasswordFileRevisionFollowsAReload()
            throws Exception
    {
        File passwordFile = write("password.db", USER_LINE + "\n");
        FileAuthenticator authenticator = new FileAuthenticator(new FileConfig()
                .setPasswordFile(passwordFile)
                .setRefreshPeriod(new Duration(1, MILLISECONDS)));
        String before = authenticator.loadedRevision();

        write("password.db", USER_LINE + "\n" + OTHER_USER_LINE + "\n");
        Thread.sleep(50);

        assertThat(authenticator.loadedRevision()).isNotEqualTo(before);
        assertThat(authenticator.loadedRevision()).isEqualTo(fingerprint(USER_LINE + "\n" + OTHER_USER_LINE + "\n"));
        assertThat(authenticator.createAuthenticatedPrincipal("user_2", "user123").getName()).isEqualTo("user_2");
    }

    @Test
    void testPasswordRotationReplacesWarmedCacheAndRevision()
            throws IOException
    {
        File passwordFile = write("password.db", USER_LINE + "\n");
        PasswordStore before = new PasswordStore(passwordFile, 1000);
        assertThat(before.authenticate("user_1", "user123")).isTrue();
        assertThat(before.authenticate("user_1", "password")).isFalse();
        assertThat(before.cachedAuthentications()).hasSize(2);
        assertThat(before.revision()).contains(fingerprint(USER_LINE + "\n"));

        write("password.db", ROTATED_USER_LINE + "\n");

        assertThat(before.authenticate("user_1", "user123")).isTrue();
        assertThat(before.authenticate("user_1", "password")).isFalse();
        assertThat(before.revision()).contains(fingerprint(USER_LINE + "\n"));

        PasswordStore after = new PasswordStore(passwordFile, 1000);
        assertThat(after.cachedAuthentications()).isEmpty();
        assertThat(after.authenticate("user_1", "user123")).isFalse();
        assertThat(after.authenticate("user_1", "password")).isTrue();
        assertThat(after.cachedAuthentications()).hasSize(2);
        assertThat(after.revision()).contains(fingerprint(ROTATED_USER_LINE + "\n"));
    }

    @Test
    void testMetadataOnlyChangeReplacesClassificationAndFingerprint()
            throws IOException
    {
        String beforeContent = "# trufflehog-auth:1\n# trufflehog-target {\"principal\":\"user_1\",\"backend\":\"hoglake\"}\n" + USER_LINE + "\n";
        String afterContent = "# trufflehog-auth:1\n# trufflehog-target {\"principal\":\"user_1\",\"backend\":\"ducklake\"}\n" + USER_LINE + "\n";
        File passwordFile = write("metadata.db", beforeContent);
        PasswordStore before = new PasswordStore(passwordFile, 1000, true);
        assertThat(before.authenticate("user_1", "user123")).isTrue();
        assertThat(before.cachedAuthentications()).hasSize(1);
        assertThat(before.revision()).contains(fingerprint(beforeContent));

        write("metadata.db", afterContent);
        PasswordStore after = new PasswordStore(passwordFile, 1000, true);

        assertThat(before.revision()).contains(fingerprint(beforeContent));
        assertThat(before.principal("user_1")).isEqualTo(AuthenticatedPasswordPrincipal.tenant("user_1", HOGLAKE));
        assertThat(after.revision()).contains(fingerprint(afterContent));
        assertThat(after.revision()).isNotEqualTo(before.revision());
        assertThat(after.principal("user_1")).isEqualTo(AuthenticatedPasswordPrincipal.tenant("user_1", DUCKLAKE));
        assertThat(after.cachedAuthentications()).isEmpty();
        assertThat(after.authenticate("user_1", "user123")).isTrue();
        assertThat(after.cachedAuthentications()).hasSize(1);
        var authenticator = new FileAuthenticator(new FileConfig().setPasswordFile(passwordFile).setAuthMetadataEnabled(true));
        assertThat(authenticator.loadedRevision()).isEqualTo(fingerprint(afterContent));
        assertThat(authenticator.createAuthenticatedIdentity("user_1", "user123").orElseThrow().getPrincipal())
                .contains(AuthenticatedPasswordPrincipal.tenant("user_1", DUCKLAKE));
    }

    @Test
    void testAuthenticatorReloadRejectsTheOldPassword()
            throws IOException
    {
        File passwordFile = write("password.db", ROTATED_USER_LINE + "\n");
        FileAuthenticator authenticator = new FileAuthenticator(new FileConfig()
                .setPasswordFile(passwordFile)
                .setRefreshPeriod(new Duration(100, MILLISECONDS)));
        assertThat(authenticator.createAuthenticatedPrincipal("user_1", "password").getName()).isEqualTo("user_1");
        assertThatThrownBy(() -> authenticator.createAuthenticatedPrincipal("user_1", "user123"))
                .isInstanceOf(AccessDeniedException.class);

        write("password.db", USER_LINE + "\n");

        assertEventually(new Duration(5, SECONDS), () -> assertThat(authenticator.loadedRevision()).isEqualTo(fingerprint(USER_LINE + "\n")));
        assertThatThrownBy(() -> authenticator.createAuthenticatedPrincipal("user_1", "password"))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(authenticator.createAuthenticatedPrincipal("user_1", "user123").getName()).isEqualTo("user_1");
    }

    /**
     * The important half: a file that has been replaced but is not in effect yet must not be
     * reported as loaded, or a controller would open a gate this process cannot honor.
     */
    @Test
    void testRevisionDoesNotFollowAFileThatIsNotInEffectYet()
            throws IOException
    {
        File passwordFile = write("password.db", USER_LINE + "\n");
        FileAuthenticator authenticator = new FileAuthenticator(new FileConfig()
                .setPasswordFile(passwordFile)
                .setRefreshPeriod(new Duration(30, SECONDS)));
        String before = authenticator.loadedRevision();

        write("password.db", USER_LINE + "\n" + OTHER_USER_LINE + "\n");

        assertThat(authenticator.loadedRevision()).isEqualTo(before);
        assertThatThrownBy(() -> authenticator.createAuthenticatedPrincipal("user_2", "user123"))
                .isInstanceOf(AccessDeniedException.class);
    }

    @Test
    void testGroupFileRevisionIsTheFingerprintOfTheLoadedFile()
            throws Exception
    {
        File groupFile = write("group.txt", "group_a:user_1\n");
        FileGroupProvider groupProvider = new FileGroupProvider(new FileGroupConfig()
                .setGroupFile(groupFile)
                .setRefreshPeriod(new Duration(1, MILLISECONDS)));

        assertThat(groupProvider.loadedRevision()).isEqualTo(fingerprint("group_a:user_1\n"));

        write("group.txt", "group_a:user_1,user_2\n");
        Thread.sleep(50);

        assertThat(groupProvider.loadedRevision()).isEqualTo(fingerprint("group_a:user_1,user_2\n"));
        assertThat(groupProvider.getGroups("user_2")).containsExactly("group_a");
    }

    @Test
    void testSupportedFormatIsReportedWhenMetadataIsEnabled()
            throws IOException
    {
        File passwordFile = write("password.db", "# trufflehog-auth:2\n" + USER_LINE + "\n");
        FileAuthenticator authenticator = new FileAuthenticator(new FileConfig()
                .setPasswordFile(passwordFile)
                .setAuthMetadataEnabled(true));

        assertThat(authenticator.supportedConfigurationFormat()).contains("2");
    }

    @Test
    void testSupportedFormatIsNotReportedWithoutMetadata()
            throws IOException
    {
        File passwordFile = write("password.db", USER_LINE + "\n");

        assertThat(new FileAuthenticator(new FileConfig().setPasswordFile(passwordFile)).supportedConfigurationFormat()).isEmpty();
    }

    @Test
    void testSupportedFormatDoesNotDependOnThePasswordFile()
            throws IOException
    {
        FileConfig missing = new FileConfig()
                .setPasswordFile(temporaryDirectory.resolve("missing.db").toFile())
                .setAuthMetadataEnabled(true);
        FileConfig invalid = new FileConfig()
                .setPasswordFile(write("invalid.db", "# trufflehog-auth:9\nnot a password row\n"))
                .setAuthMetadataEnabled(true);

        for (FileConfig config : new FileConfig[] {missing, invalid}) {
            FileAuthenticator authenticator = new FileAuthenticator(config);

            assertThat(authenticator.supportedConfigurationFormat()).contains("2");
            assertThatThrownBy(authenticator::loadedRevision).isInstanceOf(RuntimeException.class);
            assertThat(authenticator.supportedConfigurationFormat()).contains("2");
        }
    }

    /**
     * A reader that reports a version has to accept it, and must not accept the next one, or a
     * controller would publish a file that this process rejects.
     */
    @Test
    void testReportedFormatIsExactlyWhatTheParserAccepts()
            throws IOException
    {
        int reported = Integer.parseInt(new FileAuthenticator(new FileConfig()
                .setPasswordFile(write("password.db", USER_LINE + "\n"))
                .setAuthMetadataEnabled(true))
                .supportedConfigurationFormat()
                .orElseThrow());

        assertThat(reported).isEqualTo(PasswordFileMetadata.MAXIMUM_SUPPORTED_VERSION);
        for (int version = 1; version <= reported; version++) {
            assertThat(PasswordFileMetadata.parse(List.of("# trufflehog-auth:" + version, USER_LINE)).credentialLines())
                    .containsExactly("", USER_LINE);
        }
        assertThatThrownBy(() -> PasswordFileMetadata.parse(List.of("# trufflehog-auth:" + (reported + 1), USER_LINE)))
                .isInstanceOf(TrinoException.class)
                .hasMessageContaining("Invalid authentication metadata");
    }

    /**
     * The fingerprint is a published contract: a controller computes it from the bytes it wrote.
     */
    private static String fingerprint(String content)
    {
        return "sha256:" + base16().lowerCase().encode(Hashing.sha256().hashBytes(content.getBytes(UTF_8)).asBytes());
    }

    private File write(String name, String content)
            throws IOException
    {
        Path file = temporaryDirectory.resolve(name);
        Files.writeString(file, content);
        return file.toFile();
    }
}
