package emotionprocessing

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"strconv"
	"strings"
	"time"
)

type Classifier interface {
	Classify(ctx context.Context, imageBase64 string) (Classification, error)
}

type Clock interface {
	Now() time.Time
}

type EmotionLogStore interface {
	Save(ctx context.Context, log EmotionLog) error
}

type ErrorCategory string

const (
	ErrorCategoryValidation     ErrorCategory = "validation"
	ErrorCategoryClassification ErrorCategory = "classification"
	ErrorCategoryPersistence    ErrorCategory = "persistence"
	ErrorCategoryCancellation   ErrorCategory = "cancellation"
)

type JobError struct {
	Category ErrorCategory
	Err      error
}

func (e *JobError) Error() string {
	return fmt.Sprintf("%s: %v", e.Category, e.Err)
}

func (e *JobError) Unwrap() error {
	return e.Err
}

type Job struct {
	classifier Classifier
	clock      Clock
	store      EmotionLogStore
}

func NewJob(classifier Classifier, clock Clock, store EmotionLogStore) *Job {
	return &Job{
		classifier: classifier,
		clock:      clock,
		store:      store,
	}
}

func (j *Job) Process(
	ctx context.Context,
	request EmotionRequest,
) (EmotionLog, error) {
	if err := ctx.Err(); err != nil {
		return jobFailure(ErrorCategoryCancellation, err)
	}

	userID, err := validateRequest(request)
	if err != nil {
		return jobFailure(ErrorCategoryValidation, err)
	}

	if err := ctx.Err(); err != nil {
		return jobFailure(ErrorCategoryCancellation, err)
	}

	classification, err := j.classifier.Classify(ctx, request.ImageBase64)
	if err != nil {
		return jobFailure(adapterErrorCategory(
			err,
			ErrorCategoryClassification,
		), err)
	}

	if err := ctx.Err(); err != nil {
		return jobFailure(ErrorCategoryCancellation, err)
	}

	log := EmotionLog{
		UserID:     userID,
		Emotion:    classification.Emotion,
		Confidence: classification.Confidence,
		CapturedAt: j.clock.Now().UTC(),
	}

	if err := ctx.Err(); err != nil {
		return jobFailure(ErrorCategoryCancellation, err)
	}

	if err := j.store.Save(ctx, log); err != nil {
		return jobFailure(adapterErrorCategory(
			err,
			ErrorCategoryPersistence,
		), err)
	}

	return log, nil
}

func validateRequest(request EmotionRequest) (int64, error) {
	userID, err := strconv.ParseInt(request.UserID, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse user ID %q: %w", request.UserID, err)
	}
	if userID < 0 {
		return 0, fmt.Errorf("user ID %q is outside the accepted range", request.UserID)
	}

	if err := validateImage(request.ImageBase64); err != nil {
		return 0, fmt.Errorf("validate image: %w", err)
	}

	return userID, nil
}

func validateImage(payload string) error {
	encoded := payload
	if strings.HasPrefix(payload, "data:") {
		header, data, ok := strings.Cut(payload, ",")
		if !ok || !strings.HasSuffix(header, ";base64") {
			return fmt.Errorf("invalid Base64 data URL")
		}
		encoded = data
	}

	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return fmt.Errorf("decode standard Base64: %w", err)
	}

	_, format, err := image.Decode(bytes.NewReader(decoded))
	if err != nil {
		return fmt.Errorf("decode PNG or JPEG: %w", err)
	}
	if format != "png" && format != "jpeg" {
		return fmt.Errorf("unsupported image format %q", format)
	}

	return nil
}

func adapterErrorCategory(err error, fallback ErrorCategory) ErrorCategory {
	if errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) {
		return ErrorCategoryCancellation
	}

	return fallback
}

func jobFailure(category ErrorCategory, err error) (EmotionLog, error) {
	return EmotionLog{}, &JobError{
		Category: category,
		Err:      err,
	}
}
