# Model Placeholders

Put the ONNX model file in this directory before running the emotion processor.
The expected default filename is `emotion_model.onnx`.

The worker accepts the public ONNX contract exported by `sentience_train`:

- input `images`: uint8 NHWC `[N, 48, 48, 1]`
- output `probabilities`: float32 `[N, 4]`
- labels: `angry`, `happy`, `neutral`, `sad`

The worker resizes decoded PNG or JPEG images to 48x48 grayscale pixels. The
model owns normalization and softmax.
