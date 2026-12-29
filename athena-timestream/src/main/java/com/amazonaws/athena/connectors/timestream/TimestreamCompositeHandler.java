/*-
 * #%L
 * athena-timestream
 * %%
 * Copyright (C) 2019 - 2020 Amazon Web Services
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
package com.amazonaws.athena.connectors.timestream;

import com.amazonaws.athena.connector.lambda.connection.EnvironmentProperties;
import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import com.amazonaws.athena.connector.lambda.handlers.CompositeHandler;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;


public class TimestreamCompositeHandler
        extends CompositeHandler
{
    public TimestreamCompositeHandler()
    {
        super(new TimestreamMetadataHandler(new EnvironmentProperties().createEnvironment()), new TimestreamRecordHandler(new EnvironmentProperties().createEnvironment()));
    }

    @Override
    public Exception handleException(Exception e)
    {
        return handleTimestreamException(super.handleException(e));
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
     * Maps uncaught Timestream / AWS SDK failures to {@link AthenaConnectorException}.
     * Looks through the cause chain, and returns exceptions that are already AthenaConnectorException unchanged.
     */
    public static Exception handleTimestreamException(Exception e)
    {
        if (e instanceof AthenaConnectorException) {
            return e;
        }
        // AthenaConnectorException requires a non-null message, which e.g. a bare NullPointerException may not have.
        String message = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
        return new AthenaConnectorException(message, e, ErrorDetails.builder()
                .errorCode(getErrorCode(e).toString())
                .build());
    }

    private static FederationSourceErrorCode getErrorCode(Exception e)
    {
        if (findCause(e, ApiCallTimeoutException.class) != null
                || findCause(e, ApiCallAttemptTimeoutException.class) != null) {
            return FederationSourceErrorCode.OPERATION_TIMEOUT_EXCEPTION;
        }

        AwsServiceException awsServiceException = findCause(e, AwsServiceException.class);
        if (awsServiceException == null) {
            return FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION;
        }

        // Timestream Query and Write share error code names, so the AWS error code covers both clients.
        // Glue and S3 (spill) errors are also AwsServiceException and are classified here.
        String awsErrorCode = awsServiceException.awsErrorDetails() != null
                ? awsServiceException.awsErrorDetails().errorCode()
                : null;
        if (awsErrorCode != null) {
            switch (awsErrorCode) {
                case "AccessDeniedException":
                    return FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION;
                case "ThrottlingException":
                case "ServiceQuotaExceededException":
                    return FederationSourceErrorCode.THROTTLING_EXCEPTION;
                case "ResourceNotFoundException":
                case "EntityNotFoundException":
                    return FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION;
                case "ValidationException":
                case "ConflictException":
                case "QueryExecutionException":
                    return FederationSourceErrorCode.INVALID_INPUT_EXCEPTION;
                case "InternalServerException":
                case "InvalidEndpointException":
                    return FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION;
                default:
                    break;
            }
        }

        if (awsServiceException.statusCode() > 0) {
            return mapHTTPErrorCode(awsServiceException.statusCode());
        }
        return FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION;
    }
}
