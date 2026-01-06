package aslinger.service;

import ai.onnxruntime.OnnxTensor;
import ai.onnxruntime.OrtEnvironment;
import ai.onnxruntime.OrtSession;
import aslinger.model.Transaction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;

import java.nio.FloatBuffer;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OnnxAIServiceTest {

    @Mock OrtEnvironment env;
    @Mock OrtSession session;
    @Mock OrtSession.Result result;
    @Mock OnnxTensor tensor;
    @Mock OnnxTensor output;

    @Test
    void testIsFraud_ReturnsTrue() throws Exception {
        // Inject mocks via constructor
        OnnxAIService service = new OnnxAIService(env, session);
        Transaction tx = new Transaction("t1", "id1", "u1", 100.0, System.currentTimeMillis());

        // Mock the static OnnxTensor.createTensor call
        try (MockedStatic<OnnxTensor> staticMock = mockStatic(OnnxTensor.class)) {
            staticMock.when(() -> OnnxTensor.createTensor(eq(env), any(FloatBuffer.class), any(long[].class)))
                    .thenReturn(tensor);

            // Mock the Session execution
            when(session.run(any())).thenReturn(result);
            when(result.get(0)).thenReturn(output);
            when(output.getValue()).thenReturn(new long[]{1L}); // 1L = Fraud

            assertTrue(service.isFraud(tx));
        }
    }
}