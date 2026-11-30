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
import com.mongodb.MongoException;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;

/**
 * Boilerplate composite handler that allows us to use a single Lambda function for both
 * Metadata and Data. In this case we just compose DocDBMetadataHandler and DocDBRecordHandler.
 */
public class DocDBCompositeHandler
        extends CompositeHandler
{
    public DocDBCompositeHandler()
    {
        super(new DocDBMetadataHandler(new DocDBEnvironmentProperties().createEnvironment()), new DocDBRecordHandler(new DocDBEnvironmentProperties().createEnvironment()));
    }

    @Override
    public Exception handleException(Exception e)
    {
        return handleDocDBException(super.handleException(e));
    }

    /**
     * Transforms exceptions into AthenaConnectorException with an error code, so they are not surfaced as plain
     * RuntimeExceptions:
     * <ul>
     *   <li>AthenaConnectorException is returned unchanged so its specific error code is kept.</li>
     *   <li>MongoDB driver exceptions are mapped to INVALID_INPUT_EXCEPTION.</li>
     *   <li>Any other exception is an unexpected failure and is mapped to INTERNAL_SERVICE_EXCEPTION.</li>
     * </ul>
     * The original exception is always kept as the cause.
     *
     * @param e The exception to handle
     * @return The transformed exception or original AthenaConnectorException
     */
    public static Exception handleDocDBException(Exception e)
    {
        if (e instanceof AthenaConnectorException) {
            return e;
        }
        FederationSourceErrorCode errorCode = (e instanceof MongoException)
                ? FederationSourceErrorCode.INVALID_INPUT_EXCEPTION
                : FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION;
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
}
