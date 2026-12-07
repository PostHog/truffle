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
package io.trino.spi.security;

import java.util.Optional;

/**
 * An optional capability of a {@link PasswordAuthenticator} that reads a versioned configuration
 * format, such as a password file with metadata.
 *
 * <p>A controller that publishes data in a newer format has to know that every process can read it
 * before it publishes. A process that was built before the format existed rejects the whole file.
 * This interface reports the newest format version the code of this process can read. That is a
 * property of the code and not of the data, so it does not depend on what is loaded right now.
 */
public interface SupportedConfigurationFormat
{
    /**
     * The newest format version this component can read, or empty if the component does not read
     * a versioned format in its current configuration. The value is opaque to the engine. It must
     * not be empty and must not throw when a value is present.
     */
    Optional<String> supportedConfigurationFormat();
}
