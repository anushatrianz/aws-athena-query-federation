/*-
 * #%L
 * athena-example
 * %%
 * Copyright (C) 2019 Amazon Web Services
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
import com.amazonaws.athena.connector.lambda.handlers.CompositeHandler;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.io.IOException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.security.cert.CertificateEncodingException;
import java.sql.SQLException;
import java.sql.SQLInvalidAuthorizationSpecException;

import static com.amazonaws.athena.connectors.vertica.VerticaSchemaUtils.installCaCertificate;
import static com.amazonaws.athena.connectors.vertica.VerticaSchemaUtils.setupNativeEnvironmentVariables;

/**
 * Boilerplate composite handler that allows us to use a single Lambda function for both
 * Metadata and Data.
 */
public class VerticaCompositeHandler
        extends CompositeHandler
{
    public VerticaCompositeHandler() throws CertificateEncodingException, IOException, NoSuchAlgorithmException, KeyStoreException
    {
        super(new VerticaMetadataHandler(new VerticaEnvironmentProperties().createEnvironment()), new VerticaRecordHandler(new VerticaEnvironmentProperties().createEnvironment()));
        installCaCertificate();
        setupNativeEnvironmentVariables();
    }

    @Override
    public Exception handleException(Exception e)
    {
        return handleVerticaException(super.handleException(e));
    }

    /**
     * Athena only receives the Lambda error message, so include the federation error code in that text.
     */
    @Override
    protected boolean appendErrorCodeToMessage()
    {
        return true;
    }

    /**
     * Maps uncaught Vertica / JDBC / S3 failures to {@link AthenaConnectorException}.
     * Vertica client apps should key off SQLSTATE (not numeric error codes).
     * Looks through the cause chain (pools and wrappers wrap connection failures).
     */
    public static Exception handleVerticaException(Exception e)
    {
        if (e instanceof AthenaConnectorException) {
            return e;
        }
        String message = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
        return new AthenaConnectorException(message, e, ErrorDetails.builder()
                .errorCode(getErrorCode(e).toString())
                .errorMessage(message)
                .build());
    }

    /**
     * Builds an {@link AthenaConnectorException} for a known failure site, classifying from the cause chain.
     */
    public static AthenaConnectorException toAthenaConnectorException(String message, Throwable cause)
    {
        Exception asException = cause instanceof Exception
                ? (Exception) cause
                : new RuntimeException(cause);
        FederationSourceErrorCode code = getErrorCode(asException);
        String resolved = message != null ? message
                : (cause != null && cause.getMessage() != null ? cause.getMessage() : "Vertica connector failure");
        return new AthenaConnectorException(resolved, asException, ErrorDetails.builder()
                .errorCode(code.toString())
                .errorMessage(resolved)
                .build());
    }

    private static FederationSourceErrorCode getErrorCode(Exception e)
    {
        if (findCause(e, UnknownHostException.class) != null
                || findCause(e, ConnectException.class) != null
                || findCause(e, NoRouteToHostException.class) != null) {
            return FederationSourceErrorCode.INVALID_INPUT_EXCEPTION;
        }
        if (findCause(e, SocketTimeoutException.class) != null) {
            return FederationSourceErrorCode.OPERATION_TIMEOUT_EXCEPTION;
        }
        if (findCause(e, SQLInvalidAuthorizationSpecException.class) != null) {
            return FederationSourceErrorCode.INVALID_CREDENTIALS_EXCEPTION;
        }

        S3Exception s3Exception = findCause(e, S3Exception.class);
        if (s3Exception != null) {
            return mapHTTPErrorCode(s3Exception.statusCode());
        }

        // Secrets Manager: Deny → often HTTP 400 + AccessDeniedException; missing secret → ResourceNotFoundException.
        // Prefer AWS error code over HTTP status (deny is frequently returned as 400).
        AwsServiceException awsServiceException = findCause(e, AwsServiceException.class);
        if (awsServiceException != null) {
            String awsErrorCode = awsServiceException.awsErrorDetails() != null
                    ? awsServiceException.awsErrorDetails().errorCode()
                    : null;
            if ("AccessDeniedException".equals(awsErrorCode)) {
                return FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION;
            }
            if ("ResourceNotFoundException".equals(awsErrorCode)) {
                return FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION;
            }
        }

        SQLException sqlException = findCause(e, SQLException.class);
        if (sqlException != null) {
            FederationSourceErrorCode fromSql = getErrorCodeFromSql(sqlException);
            if (fromSql != null) {
                return fromSql;
            }
        }

        return FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION;
    }

    /**
     * Maps a Vertica SQLSTATE to a {@link FederationSourceErrorCode}. Returns {@code null} for unmapped states.
     * Authentication failures (class 28 and V2000) are handled earlier as {@link SQLInvalidAuthorizationSpecException}.
     * See https://docs.rocketsoftware.com/r/vertica_26.3/en-us/error-messages/sql-state-list/index.html
     */
    private static FederationSourceErrorCode getErrorCodeFromSql(SQLException e)
    {
        String sqlState = e.getSQLState() != null ? e.getSQLState() : "";

        switch (sqlState) {
            case "42501": // INSUFFICIENT_PRIVILEGE
                return FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION;
            case "3D000": // INVALID_CATALOG_NAME (database does not exist)
            case "3F000": // INVALID_SCHEMA_NAME (schema does not exist)
            case "42V01": // UNDEFINED_TABLE
            case "42703": // UNDEFINED_COLUMN
            case "42704": // UNDEFINED_OBJECT
                return FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION;
            case "0A000": // FEATURE_NOT_SUPPORTED
                return FederationSourceErrorCode.OPERATION_NOT_SUPPORTED_EXCEPTION;
            case "42601": // SYNTAX_ERROR
            case "42702": // AMBIGUOUS_COLUMN
            case "22V02": // INVALID_TEXT_REPRESENTATION
            case "22007": // INVALID_DATETIME_FORMAT
                return FederationSourceErrorCode.INVALID_INPUT_EXCEPTION;
            case "08004": // SQLSERVER_REJECTED_ESTABLISHMENT_OF_SQLCONNECTION (session or connection limit reached)
                return FederationSourceErrorCode.THROTTLING_EXCEPTION;
            default:
                return null;
        }
    }
}
