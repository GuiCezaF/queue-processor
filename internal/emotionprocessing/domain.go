package emotionprocessing

import "time"

type EmotionRequest struct {
	UserID      string
	ImageBase64 string
}

type Emotion string

const (
	EmotionAngry   Emotion = "angry"
	EmotionHappy   Emotion = "happy"
	EmotionNeutral Emotion = "neutral"
	EmotionSad     Emotion = "sad"
)

type Classification struct {
	Emotion    Emotion
	Confidence float32
}

type EmotionLog struct {
	UserID     string
	Emotion    Emotion
	Confidence float32
	CapturedAt time.Time
}
