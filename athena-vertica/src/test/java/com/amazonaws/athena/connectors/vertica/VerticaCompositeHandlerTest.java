/*-
 * #%L
 * athena-vertica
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
package com.amazonaws.athena.connectors.vertica;

import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import org.junit.Test;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.secretsmanager.model.SecretsManagerException;

import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.sql.SQLException;
import java.sql.SQLInvalidAuthorizationSpecException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class VerticaCompositeHandlerTest
{
    @Test
    public void handleVerticaException_withSqlInvalidAuthorization_returnsInvalidCredentials()
    {
        Exception result = VerticaCompositeHandler.handleVerticaException(
                new SQLInvalidAuthorizationSpecException("bad credentials", "28000"));
        assertEquals(FederationSourceErrorCode.INVALID_CREDENTIALS_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleVerticaException_withInsufficientPrivilegeSqlState_returnsAccessDenied()
    {
        Exception result = VerticaCompositeHandler.handleVerticaException(
                new SQLException("Permission denied for table", "42501"));
        assertEquals(FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleVerticaException_withUndefinedTableSqlState_returnsEntityNotFound()
    {
        Exception result = VerticaCompositeHandler.handleVerticaException(
                new SQLException("Relation \"public.missing\" does not exist", "42V01"));
        assertEquals(FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleVerticaException_withInvalidCatalogOrSchemaSqlState_returnsEntityNotFound()
    {
        assertSqlStateMapsToErrorCode("3D000", FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION);
        assertSqlStateMapsToErrorCode("3F000", FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION);
    }

    @Test
    public void handleVerticaException_withUndefinedColumnOrObjectSqlState_returnsEntityNotFound()
    {
        assertSqlStateMapsToErrorCode("42703", FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION);
        assertSqlStateMapsToErrorCode("42704", FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION);
    }

    @Test
    public void handleVerticaException_withFeatureNotSupportedSqlState_returnsOperationNotSupported()
    {
        assertSqlStateMapsToErrorCode("0A000", FederationSourceErrorCode.OPERATION_NOT_SUPPORTED_EXCEPTION);
    }

    @Test
    public void handleVerticaException_withInvalidQuerySqlState_returnsInvalidInput()
    {
        for (String sqlState : new String[] {"42601", "42702", "22V02", "22007"}) {
            assertSqlStateMapsToErrorCode(sqlState, FederationSourceErrorCode.INVALID_INPUT_EXCEPTION);
        }
    }

    @Test
    public void handleVerticaException_withSessionLimitSqlState_returnsThrottling()
    {
        assertSqlStateMapsToErrorCode("08004", FederationSourceErrorCode.THROTTLING_EXCEPTION);
    }

    @Test
    public void handleVerticaException_withUnmappedOrMissingSqlState_returnsInternalService()
    {
        assertSqlStateMapsToErrorCode("VX001", FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION);
        assertSqlStateMapsToErrorCode(null, FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION);
    }

    @Test
    public void handleVerticaException_withUnknownHost_returnsInvalidInput()
    {
        SQLException sql = new SQLException("login failure", new UnknownHostException("bad.host.example"));
        Exception result = VerticaCompositeHandler.handleVerticaException(sql);
        assertEquals(FederationSourceErrorCode.INVALID_INPUT_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleVerticaException_withConnectException_returnsInvalidInput()
    {
        Exception result = VerticaCompositeHandler.handleVerticaException(
                new RuntimeException("pool init", new ConnectException("Connection refused")));
        assertEquals(FederationSourceErrorCode.INVALID_INPUT_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleVerticaException_withSocketTimeout_returnsOperationTimeout()
    {
        Exception result = VerticaCompositeHandler.handleVerticaException(
                new RuntimeException("timeout", new SocketTimeoutException("Read timed out")));
        assertEquals(FederationSourceErrorCode.OPERATION_TIMEOUT_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleVerticaException_withS3AccessDenied_returnsAccessDenied()
    {
        S3Exception s3Denied = (S3Exception) S3Exception.builder()
                .statusCode(403)
                .message("Access Denied")
                .build();
        Exception result = VerticaCompositeHandler.handleVerticaException(s3Denied);
        assertEquals(FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleVerticaException_withS3NotFound_returnsEntityNotFound()
    {
        S3Exception s3Missing = (S3Exception) S3Exception.builder()
                .statusCode(404)
                .message("The specified bucket does not exist")
                .build();
        Exception result = VerticaCompositeHandler.handleVerticaException(s3Missing);
        assertEquals(FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleVerticaException_withSecretsManagerAccessDeniedHttp400_returnsAccessDenied()
    {
        SecretsManagerException secretsDenied = (SecretsManagerException) SecretsManagerException.builder()
                .statusCode(400)
                .awsErrorDetails(AwsErrorDetails.builder()
                        .errorCode("AccessDeniedException")
                        .errorMessage("not authorized to perform: secretsmanager:GetSecretValue")
                        .build())
                .message("User is not authorized to perform: secretsmanager:GetSecretValue")
                .build();

        Exception result = VerticaCompositeHandler.handleVerticaException(secretsDenied);
        assertEquals(FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleVerticaException_withSecretsManagerSecretNotFound_returnsEntityNotFound()
    {
        SecretsManagerException missing = (SecretsManagerException) SecretsManagerException.builder()
                .statusCode(400)
                .awsErrorDetails(AwsErrorDetails.builder()
                        .errorCode("ResourceNotFoundException")
                        .errorMessage("Secrets Manager can't find the specified secret.")
                        .build())
                .message("Secrets Manager can't find the specified secret.")
                .build();

        Exception result = VerticaCompositeHandler.handleVerticaException(missing);
        assertEquals(FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleVerticaException_withOtherFailure_returnsInternalService()
    {
        Exception result = VerticaCompositeHandler.handleVerticaException(new RuntimeException("other"));
        assertEquals(FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION.toString(), errorCode(result));
    }

    @Test
    public void handleVerticaException_withAthenaConnectorException_returnsSame()
    {
        AthenaConnectorException original = new AthenaConnectorException("already mapped",
                ErrorDetails.builder()
                        .errorCode(FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION.toString()).build());
        assertSame(original, VerticaCompositeHandler.handleVerticaException(original));
    }

    @Test
    public void toAthenaConnectorException_classifiesSqlCause()
    {
        AthenaConnectorException result = VerticaCompositeHandler.toAthenaConnectorException(
                "Exception in executing query in vertica ",
                new SQLException("Permission denied", "42501"));
        assertEquals(FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION.toString(),
                result.getErrorDetails().errorCode());
        assertTrue(result.getMessage().contains("Exception in executing query in vertica"));
    }

    private static void assertSqlStateMapsToErrorCode(String sqlState, FederationSourceErrorCode expected)
    {
        Exception result = VerticaCompositeHandler.handleVerticaException(
                new RuntimeException("wrapped", new SQLException("Vertica error", sqlState)));
        assertEquals(sqlState, expected.toString(), errorCode(result));
    }

    private static String errorCode(Exception e)
    {
        assertTrue(e instanceof AthenaConnectorException);
        return ((AthenaConnectorException) e).getErrorDetails().errorCode();
    }
}
