/*-
 * #%L
 * athena-saphana
 * %%
 * Copyright (C) 2019-2026 Amazon Web Services
 * %%
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 * #L%
 */
package com.amazonaws.athena.connectors.saphana;

import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import org.junit.Test;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;

import java.sql.SQLException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class SaphanaCompositeHandlerTest
{
    @Test
    public void handleSaphanaException_withSaphanaAuthVendorCode_returnsInvalidCredentials()
    {
        SQLException authFailed = new SQLException("[10]: authentication failed", "28000", 10);
        RuntimeException poolInit = new RuntimeException(
                "Failed to initialize pool: [10]: authentication failed", authFailed);

        Exception result = SaphanaCompositeHandler.handleSaphanaException(poolInit);

        assertEquals(FederationSourceErrorCode.INVALID_CREDENTIALS_EXCEPTION.toString(), errorCode(result));
        assertSame(poolInit, result.getCause());
    }

    @Test
    public void handleSaphanaException_withSqlState28000_returnsInvalidCredentials()
    {
        Exception result = SaphanaCompositeHandler.handleSaphanaException(
                new SQLException("authentication failed", "28000"));
        assertEquals(FederationSourceErrorCode.INVALID_CREDENTIALS_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleSaphanaException_withSaphanaInsufficientPrivilege_returnsAccessDenied()
    {
        Exception result = SaphanaCompositeHandler.handleSaphanaException(
                new SQLException("insufficient privilege", "42501", 258));
        assertEquals(FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleSaphanaException_withSaphanaInvalidTable_returnsEntityNotFound()
    {
        Exception result = SaphanaCompositeHandler.handleSaphanaException(
                new SQLException("invalid table name", null, 259));
        assertEquals(FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleSaphanaException_withOtherSqlException_returnsInternalService()
    {
        Exception result = SaphanaCompositeHandler.handleSaphanaException(
                new SQLException("some other saphana error", "HY000", 1));
        assertEquals(FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleSaphanaException_withNonSql_returnsInternalService()
    {
        Exception result = SaphanaCompositeHandler.handleSaphanaException(new RuntimeException("other"));
        assertEquals(FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleSaphanaException_withAthenaConnectorException_returnsSame()
    {
        AthenaConnectorException original = new AthenaConnectorException("already mapped",
                ErrorDetails.builder()
                        .errorCode(FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION.toString()).build());
        assertSame(original, SaphanaCompositeHandler.handleSaphanaException(original));
    }

    private static String errorCode(Exception e)
    {
        assertTrue(e instanceof AthenaConnectorException);
        return ((AthenaConnectorException) e).getErrorDetails().errorCode();
    }
}
