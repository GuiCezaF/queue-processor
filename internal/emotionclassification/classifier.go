package emotionclassification

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"image"
	"image/color"
	_ "image/jpeg"
	_ "image/png"
	"math"
	"os"
	"strings"
	"sync"

	"github.com/GuiCezaF/queue-processor/internal/emotionprocessing"
	"golang.org/x/image/draw"
)

const (
	imageWidth      = 48
	imageHeight     = 48
	modelInputName  = "images"
	modelOutputName = "probabilities"
)

var (
	errClassifierActive = errors.New("an emotion classifier is already active")
	errClassifierClosed = errors.New("emotion classifier is closed")

	lifecycle = struct {
		sync.Mutex
		active bool
	}{}
)

// Config contains every path needed to construct a classifier. The classifier
// never reads environment variables or searches for either artifact.
type Config struct {
	ModelPath          string
	RuntimeLibraryPath string
}

// Classifier translates an encoded image directly into a domain
// classification while keeping inference details private.
type Classifier struct {
	mu sync.RWMutex

	inference inference
	closed    bool
	closeOnce sync.Once
	closeErr  error
}

var _ emotionprocessing.Classifier = (*Classifier)(nil)

type inference interface {
	Run(context.Context, []uint8) ([]float32, error)
	Close() error
}

type runtimeAPI interface {
	Initialize(string) error
	NewSession(string) (inferenceSession, error)
	DestroyEnvironment() error
}

type inferenceSession interface {
	Run(context.Context, []uint8) ([]float32, error)
	Close() error
}

type managedInference struct {
	runtime runtimeAPI
	session inferenceSession
}

// New constructs the production ONNX-backed classifier.
func New(config Config) (*Classifier, error) {
	return newWithRuntime(config, onnxRuntime{})
}

func newWithRuntime(config Config, runtime runtimeAPI) (*Classifier, error) {
	if err := validateConfig(config); err != nil {
		return nil, err
	}

	lifecycle.Lock()
	defer lifecycle.Unlock()

	if lifecycle.active {
		return nil, errClassifierActive
	}

	adapter, err := openInference(config, runtime)
	if err != nil {
		return nil, err
	}
	lifecycle.active = true

	return &Classifier{inference: adapter}, nil
}

func newWithInference(adapter inference) (*Classifier, error) {
	if adapter == nil {
		return nil, errors.New("inference adapter is required")
	}

	lifecycle.Lock()
	defer lifecycle.Unlock()
	if lifecycle.active {
		return nil, errClassifierActive
	}
	lifecycle.active = true

	return &Classifier{inference: adapter}, nil
}

func validateConfig(config Config) error {
	if err := validateFile("model", config.ModelPath); err != nil {
		return err
	}
	if err := validateFile("ONNX Runtime shared library", config.RuntimeLibraryPath); err != nil {
		return err
	}
	return nil
}

func validateFile(name, path string) error {
	if strings.TrimSpace(path) == "" {
		return fmt.Errorf("%s path is required", name)
	}

	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("validate %s path %q: %w", name, path, err)
	}
	if info.IsDir() {
		return fmt.Errorf("validate %s path %q: path is a directory", name, path)
	}
	return nil
}

func openInference(config Config, runtime runtimeAPI) (inference, error) {
	if err := runtime.Initialize(config.RuntimeLibraryPath); err != nil {
		rollbackErr := runtime.DestroyEnvironment()
		return nil, errors.Join(
			fmt.Errorf("initialize ONNX Runtime: %w", err),
			wrapIfError("rollback ONNX environment", rollbackErr),
		)
	}

	session, err := runtime.NewSession(config.ModelPath)
	if err != nil {
		rollbackErr := runtime.DestroyEnvironment()
		return nil, errors.Join(
			fmt.Errorf("create ONNX session: %w", err),
			wrapIfError("rollback ONNX environment", rollbackErr),
		)
	}

	return &managedInference{runtime: runtime, session: session}, nil
}

func (i *managedInference) Run(
	ctx context.Context,
	input []uint8,
) ([]float32, error) {
	return i.session.Run(ctx, input)
}

func (i *managedInference) Close() error {
	return errors.Join(
		wrapIfError("destroy ONNX session", i.session.Close()),
		wrapIfError("destroy ONNX environment", i.runtime.DestroyEnvironment()),
	)
}

func wrapIfError(operation string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", operation, err)
}

// Classify decodes, prepares and classifies one PNG or JPEG image.
func (c *Classifier) Classify(
	ctx context.Context,
	imageBase64 string,
) (emotionprocessing.Classification, error) {
	if c == nil {
		return emotionprocessing.Classification{}, errClassifierClosed
	}

	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed {
		return emotionprocessing.Classification{}, errClassifierClosed
	}
	if err := ctx.Err(); err != nil {
		return emotionprocessing.Classification{}, fmt.Errorf(
			"classification canceled before inference: %w",
			err,
		)
	}

	img, err := decodeImage(imageBase64)
	if err != nil {
		return emotionprocessing.Classification{}, err
	}
	input := preprocess(img)

	probabilities, err := c.inference.Run(ctx, input)
	if err != nil {
		return emotionprocessing.Classification{}, fmt.Errorf(
			"run emotion inference: %w",
			err,
		)
	}
	if err := ctx.Err(); err != nil {
		return emotionprocessing.Classification{}, fmt.Errorf(
			"classification canceled during inference: %w",
			err,
		)
	}

	return classificationFromProbabilities(probabilities)
}

// Close prevents new classifications, waits for active calls, then destroys
// the session and environment. Every call returns the first close result.
func (c *Classifier) Close() error {
	if c == nil {
		return nil
	}

	c.closeOnce.Do(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.closed = true
		c.closeErr = c.inference.Close()

		lifecycle.Lock()
		lifecycle.active = false
		lifecycle.Unlock()
	})

	return c.closeErr
}

func decodeImage(payload string) (image.Image, error) {
	encoded := payload
	if strings.HasPrefix(payload, "data:") {
		header, data, ok := strings.Cut(payload, ",")
		if !ok || !strings.HasSuffix(header, ";base64") {
			return nil, errors.New("decode image: invalid Base64 data URL")
		}
		encoded = data
	}

	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("decode image Base64: %w", err)
	}
	img, format, err := image.Decode(bytes.NewReader(decoded))
	if err != nil {
		return nil, fmt.Errorf("decode PNG or JPEG image: %w", err)
	}
	if format != "png" && format != "jpeg" {
		return nil, fmt.Errorf("decode image: unsupported format %q", format)
	}
	return img, nil
}

func preprocess(img image.Image) []uint8 {
	resized := image.NewRGBA(image.Rect(0, 0, imageWidth, imageHeight))
	draw.ApproxBiLinear.Scale(
		resized,
		resized.Bounds(),
		img,
		img.Bounds(),
		draw.Over,
		nil,
	)

	input := make([]uint8, imageWidth*imageHeight)
	for y := range imageHeight {
		for x := range imageWidth {
			gray := color.GrayModel.Convert(resized.At(x, y)).(color.Gray)
			input[y*imageWidth+x] = gray.Y
		}
	}
	return input
}

func classificationFromProbabilities(
	probabilities []float32,
) (emotionprocessing.Classification, error) {
	if len(probabilities) != 4 {
		return emotionprocessing.Classification{}, fmt.Errorf(
			"invalid model output: got %d probabilities, want 4",
			len(probabilities),
		)
	}

	var sum float32
	for index, probability := range probabilities {
		if math.IsNaN(float64(probability)) ||
			math.IsInf(float64(probability), 0) || probability < 0 {
			return emotionprocessing.Classification{}, fmt.Errorf(
				"invalid model probability at index %d: %v",
				index,
				probability,
			)
		}
		sum += probability
	}
	if math.Abs(float64(sum-1)) > 1e-5 {
		return emotionprocessing.Classification{}, fmt.Errorf(
			"invalid model probabilities: sum = %v, want 1",
			sum,
		)
	}

	labels := [...]emotionprocessing.Emotion{
		emotionprocessing.EmotionAngry,
		emotionprocessing.EmotionHappy,
		emotionprocessing.EmotionNeutral,
		emotionprocessing.EmotionSad,
	}
	best := 0
	for index := 1; index < len(probabilities); index++ {
		if probabilities[index] > probabilities[best] {
			best = index
		}
	}

	return emotionprocessing.Classification{
		Emotion:    labels[best],
		Confidence: probabilities[best],
	}, nil
}
