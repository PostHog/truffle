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
package io.trino.parquet.variant;

/// A VARIANT value that cannot be written, because its encoding is invalid: for example
/// a truncated value, or an object with two fields of the same name. The value comes from
/// the user, so a caller reports it as a user error.
public class InvalidVariantException
        extends IllegalArgumentException
{
    public InvalidVariantException(String message)
    {
        super(message);
    }

    public InvalidVariantException(String message, Throwable cause)
    {
        super(message, cause);
    }
}
