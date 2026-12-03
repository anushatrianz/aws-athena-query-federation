

/*-
 * #%L
 * athena-saphana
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
package com.amazonaws.athena.connectors.saphana;

import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import com.amazonaws.athena.connector.lambda.handlers.CompositeHandler;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;

import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.sql.SQLException;

/**
 * Boilerplate composite handler that allows us to use a single Lambda function for both
 * Metadata and Data. In this case we just compose {@link SaphanaMetadataHandler} and {@link SaphanaRecordHandler}.
 *
 * Recommend using {@link SaphanaMuxCompositeHandler} instead.
 */
public class SaphanaCompositeHandler
        extends CompositeHandler
{
    /** SAPHANA {@code ERR_AUTHENTICATION_FAILED}. */
    private static final int SAPHANA_AUTHENTICATION_FAILED = 10;
    /** SAPHANA {@code ERR_SQL_INSUFF_PRIV}. */
    private static final int SAPHANA_INSUFFICIENT_PRIVILEGE = 258;
    /** SAPHANA {@code ERR_SQL_INV_TABLE}. */
    private static final int SAPHANA_INVALID_TABLE_NAME = 259;

    public SaphanaCompositeHandler()
    {
        super(new SaphanaMetadataHandler(new SaphanaEnvironmentProperties().createEnvironment()), new SaphanaRecordHandler(new SaphanaEnvironmentProperties().createEnvironment()));
    }

    @Override
    public Exception handleException(Exception e)
    {
        return handleSaphanaException(super.handleException(e));
    }

    /**
     * Maps SAPHANA / JDBC failures to {@link AthenaConnectorException} using SAPHANA vendor codes
     * and the few SQLSTATE values SAPHANA is known to return (e.g. {@code 28000} for auth).
     * Looks through the cause chain (Hikari wraps connection failures).
     */
    public static Exception handleSaphanaException(Exception e)
    {
        if (e instanceof AthenaConnectorException) {
            return e;
        }
        SQLException sqlException = findCause(e, SQLException.class);
        if (sqlException == null) {
            String message = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
            return new AthenaConnectorException(message, e, ErrorDetails.builder()
                    .errorCode(FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION.toString())
                    .build());
        }
        String message = e.getMessage() != null ? e.getMessage()
                : (sqlException.getMessage() != null ? sqlException.getMessage() : sqlException.getClass().getSimpleName());
        return new AthenaConnectorException(message, e, ErrorDetails.builder()
                .errorCode(getErrorCode(sqlException).toString())
                .errorMessage(message)
                .build());
    }

    private static FederationSourceErrorCode getErrorCode(SQLException e)
    {
        if (findCause(e, UnknownHostException.class) != null) {
            return FederationSourceErrorCode.INVALID_INPUT_EXCEPTION;
        }
        if (findCause(e, SocketTimeoutException.class) != null) {
            return FederationSourceErrorCode.OPERATION_TIMEOUT_EXCEPTION;
        }

        int vendorCode = e.getErrorCode();
        if (vendorCode == SAPHANA_AUTHENTICATION_FAILED || "28000".equals(e.getSQLState())) {
            // SAPHANA: [10] authentication failed, SQLSTATE 28000
            return FederationSourceErrorCode.INVALID_CREDENTIALS_EXCEPTION;
        }
        if (vendorCode == SAPHANA_INSUFFICIENT_PRIVILEGE || "42501".equals(e.getSQLState())) {
            // SAPHANA: [258] insufficient privilege
            return FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION;
        }
        if (vendorCode == SAPHANA_INVALID_TABLE_NAME) {
            // SAPHANA: [259] invalid table name
            return FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION;
        }

        return FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION;
    }

    private static <T extends Throwable> T findCause(Throwable throwable, Class<T> type)
    {
        Throwable current = throwable;
        while (current != null) {
            if (type.isInstance(current)) {
                return type.cast(current);
            }
            if (current.getCause() == current) {
                break;
            }
            current = current.getCause();
        }
        return null;
    }
}
