/*-
 * #%L
 * athena-teradata
 * %%
 * Copyright (C) 2019 - 2026 Amazon Web Services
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
package com.amazonaws.athena.connectors.teradata;

import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import org.junit.Test;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;

import java.sql.SQLException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class TeradataCompositeHandlerTest
{
    @Test
    public void handleTeradataException_withAuthVendorCode_returnsInvalidCredentials()
    {
        SQLException authFailed = new SQLException(
                "[Error 8017] [SQLState 28000] The UserId, Password or Account is invalid.", "28000", 8017);
        RuntimeException poolInit = new RuntimeException("Failed to initialize pool", authFailed);

        Exception result = TeradataCompositeHandler.handleTeradataException(poolInit);

        assertEquals(FederationSourceErrorCode.INVALID_CREDENTIALS_EXCEPTION.toString(), errorCode(result));
        assertSame(poolInit, result.getCause());
    }

    @Test
    public void handleTeradataException_withLogonFailed_returnsInvalidCredentials()
    {
        Exception result = TeradataCompositeHandler.handleTeradataException(
                new SQLException("Logon failed", null, 3003));
        assertEquals(FederationSourceErrorCode.INVALID_CREDENTIALS_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleTeradataException_withNoObjectAccess_returnsAccessDenied()
    {
        Exception result = TeradataCompositeHandler.handleTeradataException(
                new SQLException("does not have SELECT access to db.table", null, 3523));
        assertEquals(FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleTeradataException_withNoDatabaseAccess_returnsAccessDenied()
    {
        Exception result = TeradataCompositeHandler.handleTeradataException(
                new SQLException("does not have access to database", null, 3524));
        assertEquals(FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleTeradataException_withOtherSqlException_returnsInternalService()
    {
        Exception result = TeradataCompositeHandler.handleTeradataException(
                new SQLException("some other teradata error", "HY000", 1));
        assertEquals(FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleTeradataException_withNonSql_returnsInternalService()
    {
        Exception result = TeradataCompositeHandler.handleTeradataException(new RuntimeException("other"));
        assertEquals(FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleTeradataException_withAthenaConnectorException_returnsSame()
    {
        AthenaConnectorException original = new AthenaConnectorException("already mapped",
                ErrorDetails.builder()
                        .errorCode(FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION.toString()).build());
        assertSame(original, TeradataCompositeHandler.handleTeradataException(original));
    }

    private static String errorCode(Exception e)
    {
        assertTrue(e instanceof AthenaConnectorException);
        return ((AthenaConnectorException) e).getErrorDetails().errorCode();
    }
}
