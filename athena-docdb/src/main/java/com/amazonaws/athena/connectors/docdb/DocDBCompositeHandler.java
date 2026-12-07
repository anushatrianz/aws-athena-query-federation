/*-
 * #%L
 * athena-mongodb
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
package com.amazonaws.athena.connectors.docdb;

import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import com.amazonaws.athena.connector.lambda.handlers.CompositeHandler;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoException;
import com.mongodb.MongoSecurityException;
import com.mongodb.MongoTimeoutException;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;

import java.net.UnknownHostException;

/**
 * Boilerplate composite handler that allows us to use a single Lambda function for both
 * Metadata and Data. In this case we just compose DocDBMetadataHandler and DocDBRecordHandler.
 */
public class DocDBCompositeHandler
        extends CompositeHandler
{
    /**
     * MongoDB / DocumentDB server error: not authorized on database/collection.
     * @see <a href="https://www.mongodb.com/docs/manual/reference/error-codes/">MongoDB error codes</a>
     */
    private static final int MONGO_UNAUTHORIZED = 13;
    /** MongoDB / DocumentDB server error: authentication failed. */
    private static final int MONGO_AUTHENTICATION_FAILED = 18;
    /** MongoDB / DocumentDB server error: namespace (database/collection) not found. */
    private static final int MONGO_NAMESPACE_NOT_FOUND = 26;

    public DocDBCompositeHandler()
    {
        super(new DocDBMetadataHandler(new DocDBEnvironmentProperties().createEnvironment()), new DocDBRecordHandler(new DocDBEnvironmentProperties().createEnvironment()));
    }

    @Override
    public Exception handleException(Exception e)
    {
        return handleDocDBException(super.handleException(e));
    }
    
    public static Exception handleDocDBException(Exception e)
    {
        if (e instanceof AthenaConnectorException) {
            return e;
        }
        FederationSourceErrorCode errorCode = getErrorCode(e);
        // AthenaConnectorException requires a non-null message, which e.g. a bare NullPointerException may not have.
        String message = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
        return new AthenaConnectorException(
                message,
                e,
                ErrorDetails.builder()
                        .errorCode(errorCode.toString())
                        .build()
        );
    }

    private static FederationSourceErrorCode getErrorCode(Exception e)
    {
        // Wrong password / SCRAM auth failure from the driver.
        if (findCause(e, MongoSecurityException.class) != null) {
            return FederationSourceErrorCode.INVALID_CREDENTIALS_EXCEPTION;
        }

        // Bad hostname in connection string / DNS failure (often under MongoSocketOpenException).
        if (findCause(e, UnknownHostException.class) != null) {
            return FederationSourceErrorCode.INVALID_INPUT_EXCEPTION;
        }
        
        if (findCause(e, MongoTimeoutException.class) != null) {
            return FederationSourceErrorCode.OPERATION_TIMEOUT_EXCEPTION;
        }

        // Stable DocumentDB/MongoDB command error codes on the wire.
        MongoCommandException commandException = findCause(e, MongoCommandException.class);
        if (commandException != null) {
            switch (commandException.getErrorCode()) {
                case MONGO_AUTHENTICATION_FAILED:
                    return FederationSourceErrorCode.INVALID_CREDENTIALS_EXCEPTION;
                case MONGO_UNAUTHORIZED:
                    return FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION;
                case MONGO_NAMESPACE_NOT_FOUND:
                    return FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION;
                default:
                    return FederationSourceErrorCode.INVALID_INPUT_EXCEPTION;
            }
        }

        if (findCause(e, MongoException.class) != null) {
            return FederationSourceErrorCode.INVALID_INPUT_EXCEPTION;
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
