package emotionprocessing

import (
	"context"
	"fmt"
	"strconv"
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
	userID, err := strconv.ParseInt(request.UserID, 10, 64)
	if err != nil {
		return EmotionLog{}, &JobError{
			Category: ErrorCategoryValidation,
			Err:      fmt.Errorf("parse user ID %q: %w", request.UserID, err),
		}
	}

	classification, err := j.classifier.Classify(ctx, request.ImageBase64)
	if err != nil {
		return EmotionLog{}, &JobError{
			Category: ErrorCategoryClassification,
			Err:      err,
		}
	}

	log := EmotionLog{
		UserID:     userID,
		Emotion:    classification.Emotion,
		Confidence: classification.Confidence,
		CapturedAt: j.clock.Now().UTC(),
	}

	if err := j.store.Save(ctx, log); err != nil {
		return EmotionLog{}, &JobError{
			Category: ErrorCategoryPersistence,
			Err:      err,
		}
	}

	return log, nil
}
