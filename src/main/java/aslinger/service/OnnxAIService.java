package aslinger.service;

import ai.onnxruntime.OnnxTensor;
import ai.onnxruntime.OrtEnvironment;
import ai.onnxruntime.OrtSession;
import aslinger.model.Transaction;
import org.springframework.stereotype.Service;

import java.nio.FloatBuffer;
import java.util.Map;

public class OnnxAIService implements AIService {
    private final OrtEnvironment env;
    private final OrtSession session;

    public OnnxAIService(String modelPath) throws Exception {
        this.env = OrtEnvironment.getEnvironment();
        this.session = env.createSession(modelPath, new OrtSession.SessionOptions());
    }

    public OnnxAIService(OrtEnvironment env, OrtSession session) {
        this.env = env;
        this.session = session;
    }

    @Override
    public boolean isFraud(Transaction tx) {
        try {
            float amount = (float) tx.amount();
            float hour = (float) (tx.timestamp() % 24);
            float[] data = new float[]{ amount, hour };
            long[] shape = new long[]{ 1, 2 };

            try (OnnxTensor tensor = OnnxTensor.createTensor(env, FloatBuffer.wrap(data), shape)) {
                try (var result = session.run(Map.of("X", tensor))) {
                    OnnxTensor output = (OnnxTensor) result.get(0);
                    long[] labels = (long[]) output.getValue();
                    return labels[0] == 1;
                }
            }
        } catch (Exception e) {
            throw new RuntimeException("AI Inference Failed", e);
        }
    }

    @Override
    public void close() throws Exception {
        if (session != null) session.close();
        if (env != null) env.close();
    }
}