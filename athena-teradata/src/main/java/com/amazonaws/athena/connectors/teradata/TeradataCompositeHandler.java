
/*-
 * #%L
 * athena-teradata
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

package com.amazonaws.athena.connectors.teradata;

import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import com.amazonaws.athena.connector.lambda.handlers.CompositeHandler;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;

import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.sql.SQLException;

/**
 * Boilerplate composite handler that allows us to use a single Lambda function for both
 * Metadata and Data. In this case we just compose {@link TeradataMetadataHandler} and {@link TeradataRecordHandler}.
 *
 * Recommend using {@link TeradataMuxCompositeHandler} instead.
 */
public class TeradataCompositeHandler
        extends CompositeHandler
{
    // Teradata vendor error codes. Reference: Teradata Database Messages (publication B035-1096)
    // https://docs.teradata.com/r/Teradata-VantageCloud-Lake-Analytics-Database-Messages

    /** Teradata: The UserId, Password or Account is invalid. SQLSTATE 28000. */
    private static final int TERADATA_INVALID_USER_OR_PASSWORD = 8017;
    /** Teradata: Logon failed / invalid password. */
    private static final int TERADATA_LOGON_FAILED = 3003;
    /** Teradata: user does not have access to object. */
    private static final int TERADATA_NO_OBJECT_ACCESS = 3523;
    /** Teradata: user does not have access to database. */
    private static final int TERADATA_NO_DATABASE_ACCESS = 3524;
    /** Teradata: Object does not exist. */
    private static final int TERADATA_OBJECT_DOES_NOT_EXIST = 3807;
    /** Teradata: Database does not exist. */
    private static final int TERADATA_DATABASE_DOES_NOT_EXIST = 3802;

    public TeradataCompositeHandler()
    {
        super(new TeradataMetadataHandler(new TeradataEnvironmentProperties().createEnvironment()), new TeradataRecordHandler(new TeradataEnvironmentProperties().createEnvironment()));
    }

    @Override
    public Exception handleException(Exception e)
    {
        return handleTeradataException(super.handleException(e));
    }

    /**
     * Maps uncaught Teradata / JDBC failures to {@link AthenaConnectorException} using vendor error
     * codes (not SQLSTATE 42000, which Teradata reuses for both privilege and missing-object).
     * Looks through the cause chain (pools wrap connection failures).
     */
    public static Exception handleTeradataException(Exception e)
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
        if (vendorCode == TERADATA_INVALID_USER_OR_PASSWORD || vendorCode == TERADATA_LOGON_FAILED
                || "28000".equals(e.getSQLState())) {
            return FederationSourceErrorCode.INVALID_CREDENTIALS_EXCEPTION;
        }
        if (vendorCode == TERADATA_NO_OBJECT_ACCESS || vendorCode == TERADATA_NO_DATABASE_ACCESS) {
            return FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION;
        }
        if (vendorCode == TERADATA_OBJECT_DOES_NOT_EXIST || vendorCode == TERADATA_DATABASE_DOES_NOT_EXIST) {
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
