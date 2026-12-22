/*-
 * #%L
 * athena-timestream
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
package com.amazonaws.athena.connectors.timestream;

import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import org.junit.Test;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.services.glue.model.EntityNotFoundException;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;
import software.amazon.awssdk.services.timestreamquery.model.AccessDeniedException;
import software.amazon.awssdk.services.timestreamquery.model.InternalServerException;
import software.amazon.awssdk.services.timestreamquery.model.ThrottlingException;
import software.amazon.awssdk.services.timestreamquery.model.TimestreamQueryException;
import software.amazon.awssdk.services.timestreamquery.model.ValidationException;
import software.amazon.awssdk.services.timestreamwrite.model.ResourceNotFoundException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class TimestreamCompositeHandlerTest
{
    @Test
    public void handleTimestreamException_queryAccessDenied_returnsAccessDeniedError()
    {
        assertErrorCode(AccessDeniedException.builder().message("denied")
                        .awsErrorDetails(errorDetails("AccessDeniedException")).build(),
                FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION);
    }

    @Test
    public void handleTimestreamException_queryThrottling_returnsThrottlingError()
    {
        assertErrorCode(ThrottlingException.builder().message("slow down")
                        .awsErrorDetails(errorDetails("ThrottlingException")).build(),
                FederationSourceErrorCode.THROTTLING_EXCEPTION);
    }

    @Test
    public void handleTimestreamException_queryValidation_returnsInvalidInputError()
    {
        assertErrorCode(ValidationException.builder().message("bad query")
                        .awsErrorDetails(errorDetails("ValidationException")).build(),
                FederationSourceErrorCode.INVALID_INPUT_EXCEPTION);
    }

    @Test
    public void handleTimestreamException_queryInternalServer_returnsInternalServiceError()
    {
        assertErrorCode(InternalServerException.builder().message("boom")
                        .awsErrorDetails(errorDetails("InternalServerException")).build(),
                FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION);
    }

    @Test
    public void handleTimestreamException_writeResourceNotFound_returnsEntityNotFoundError()
    {
        assertErrorCode(ResourceNotFoundException.builder().message("no db")
                        .awsErrorDetails(errorDetails("ResourceNotFoundException")).build(),
                FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION);
    }

    @Test
    public void handleTimestreamException_unmappedErrorCode_fallsBackToHttpStatus()
    {
        assertErrorCode(TimestreamQueryException.builder().message("forbidden").statusCode(403)
                        .awsErrorDetails(errorDetails("SomethingNew")).build(),
                FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION);
    }

    @Test
    public void handleTimestreamException_wrappedTimestreamException_classifiesFromCause()
    {
        ThrottlingException cause = ThrottlingException.builder().message("slow down")
                .awsErrorDetails(errorDetails("ThrottlingException")).build();
        assertErrorCode(new RuntimeException("wrapper", cause), FederationSourceErrorCode.THROTTLING_EXCEPTION);
    }

    @Test
    public void handleTimestreamException_glueEntityNotFound_returnsEntityNotFoundError()
    {
        assertErrorCode(EntityNotFoundException.builder().message("no table").statusCode(400)
                        .awsErrorDetails(errorDetails("EntityNotFoundException")).build(),
                FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION);
    }

    @Test
    public void handleTimestreamException_unknownException_returnsInternalServiceError()
    {
        assertErrorCode(new IllegalStateException("other"), FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION);
    }

    @Test
    public void handleTimestreamException_exceptionWithoutMessage_usesClassName()
    {
        Exception result = TimestreamCompositeHandler.handleTimestreamException(new NullPointerException());
        assertTrue(result instanceof AthenaConnectorException);
        assertTrue(result.getMessage().startsWith("NullPointerException"));
    }

    @Test
    public void handleTimestreamException_athenaConnectorException_returnsSameException()
    {
        AthenaConnectorException ex = new AthenaConnectorException("already classified",
                ErrorDetails.builder().errorCode(FederationSourceErrorCode.INVALID_INPUT_EXCEPTION.toString()).build());
        assertSame(ex, TimestreamCompositeHandler.handleTimestreamException(ex));
    }

    private static AwsErrorDetails errorDetails(String errorCode)
    {
        return AwsErrorDetails.builder().errorCode(errorCode).build();
    }

    private static void assertErrorCode(Exception input, FederationSourceErrorCode expected)
    {
        Exception result = TimestreamCompositeHandler.handleTimestreamException(input);
        assertTrue(result instanceof AthenaConnectorException);
        AthenaConnectorException ace = (AthenaConnectorException) result;
        assertEquals(expected.toString(), ace.getErrorDetails().errorCode());
        assertSame(input, ace.getCause());
    }
}
