/*-
 * #%L
 * athena-mongodb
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
package com.amazonaws.athena.connectors.docdb;

import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import com.mongodb.MongoException;
import com.mongodb.MongoTimeoutException;
import org.junit.Test;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class DocDBCompositeHandlerTest
{
    @Test
    public void handleDocDBException_withMongoException_returnsAthenaConnectorException()
    {
        MongoException mongoException = new MongoException("Mongo failure");

        Exception result = DocDBCompositeHandler.handleDocDBException(mongoException);

        assertTrue(result instanceof AthenaConnectorException);
        AthenaConnectorException ex = (AthenaConnectorException) result;
        assertEquals(FederationSourceErrorCode.INVALID_INPUT_EXCEPTION.toString(), ex.getErrorDetails().errorCode());
        assertTrue(ex.getMessage().contains("Mongo failure"));
        assertSame("Original driver exception should be kept as the cause", mongoException, ex.getCause());
    }

    @Test
    public void handleDocDBException_withMongoExceptionSubclass_returnsAthenaConnectorException()
    {
        Exception result = DocDBCompositeHandler.handleDocDBException(new MongoTimeoutException("timed out"));

        assertTrue(result instanceof AthenaConnectorException);
    }

    @Test
    public void handleDocDBException_withNonMongoRuntimeException_returnsInternalServiceException()
    {
        RuntimeException other = new RuntimeException("not a mongo error");

        Exception result = DocDBCompositeHandler.handleDocDBException(other);

        assertTrue(result instanceof AthenaConnectorException);
        AthenaConnectorException ex = (AthenaConnectorException) result;
        assertEquals(FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION.toString(), ex.getErrorDetails().errorCode());
        assertTrue(ex.getMessage().contains("not a mongo error"));
        assertSame(other, ex.getCause());
    }

    @Test
    public void handleDocDBException_withCheckedException_returnsInternalServiceException()
    {
        Exception result = DocDBCompositeHandler.handleDocDBException(new java.io.IOException("io failure"));

        assertTrue(result instanceof AthenaConnectorException);
        assertEquals(FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION.toString(),
                ((AthenaConnectorException) result).getErrorDetails().errorCode());
    }

    @Test
    public void handleDocDBException_withNullMessage_doesNotThrowAndUsesClassName()
    {
        Exception result = DocDBCompositeHandler.handleDocDBException(new NullPointerException());

        assertTrue(result instanceof AthenaConnectorException);
        assertTrue(result.getMessage().contains("NullPointerException"));
    }

    @Test
    public void handleDocDBException_withAthenaConnectorException_returnsSameException()
    {
        AthenaConnectorException original = new AthenaConnectorException("already mapped",
                ErrorDetails.builder()
                        .errorCode(FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION.toString()).build());

        assertSame(original, DocDBCompositeHandler.handleDocDBException(original));
    }
}
