package emotionclassification

import (
	"context"
	"errors"
	"fmt"

	ort "github.com/yalue/onnxruntime_go"
)

type onnxRuntime struct{}

func (onnxRuntime) Initialize(libraryPath string) error {
	ort.SetSharedLibraryPath(libraryPath)
	return ort.InitializeEnvironment()
}

func (onnxRuntime) NewSession(modelPath string) (inferenceSession, error) {
	session, err := ort.NewDynamicAdvancedSession(
		modelPath,
		[]string{"input"},
		[]string{"logits"},
		nil,
	)
	if err != nil {
		return nil, err
	}
	return &onnxSession{session: session}, nil
}

func (onnxRuntime) DestroyEnvironment() error {
	return ort.DestroyEnvironment()
}

type onnxSession struct {
	session *ort.DynamicAdvancedSession
}

func (s *onnxSession) Run(
	ctx context.Context,
	input []float32,
) ([]float32, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("context ended before ONNX run: %w", err)
	}

	runOptions, err := ort.NewRunOptions()
	if err != nil {
		return nil, fmt.Errorf("create ONNX run options: %w", err)
	}
	defer runOptions.Destroy()

	inputTensor, err := ort.NewTensor(
		ort.NewShape(1, 1, imageHeight, imageWidth),
		input,
	)
	if err != nil {
		return nil, fmt.Errorf("create ONNX input tensor: %w", err)
	}
	defer inputTensor.Destroy()

	logits := make([]float32, 4)
	outputTensor, err := ort.NewTensor(
		ort.NewShape(1, 4),
		logits,
	)
	if err != nil {
		return nil, fmt.Errorf("create ONNX output tensor: %w", err)
	}
	defer outputTensor.Destroy()

	watcherDone := make(chan struct{})
	stopWatcher := make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-ctx.Done():
			_ = runOptions.Terminate()
		case <-stopWatcher:
		}
	}()

	runErr := s.session.RunWithOptions(
		[]ort.Value{inputTensor},
		[]ort.Value{outputTensor},
		runOptions,
	)
	close(stopWatcher)
	<-watcherDone

	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, errors.Join(
			fmt.Errorf("ONNX run canceled: %w", ctxErr),
			wrapIfError("ONNX run after cancellation", runErr),
		)
	}
	if runErr != nil {
		return nil, fmt.Errorf("run ONNX session: %w", runErr)
	}

	return logits, nil
}

func (s *onnxSession) Close() error {
	return s.session.Destroy()
}
