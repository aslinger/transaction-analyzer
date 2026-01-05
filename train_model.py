import numpy as np
from sklearn.ensemble import RandomForestClassifier
from skl2onnx import to_onnx

X = np.array([[10.0, 12], [5000.0, 3], [100.0, 14], [9000.0, 2], [20.0, 10]], dtype=np.float32)
y = np.array([0, 1, 0, 1, 0]) # 0=Legit, 1=Fraud

clf = RandomForestClassifier(n_estimators=10)
clf.fit(X, y)

onx = to_onnx(clf, X[:1], target_opset=12)

with open("fraud_model.onnx", "wb") as f:
    f.write(onx.SerializeToString())

print("✅ Model saved to fraud_model.onnx")