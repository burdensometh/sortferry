package runwriter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"sortferry/stableorder"
)

type Submission struct {
	Worker      string              `json:"worker"`
	Request     string              `json:"request"`
	Records     []stableorder.Input `json:"records"`
	DelayMillis int                 `json:"ingress_delay_ms,omitempty"`
}

func (s Submission) InputHash() (string, error) {
	if len(s.Records) == 0 || len(s.Records) > stableorder.MaxRecords ||
		s.DelayMillis < 0 || s.DelayMillis > 15000 {
		return "", errors.New("invalid submission size or delay")
	}
	body, err := json.Marshal(s.Records)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:]), nil
}

type Activity struct {
	Lane      string    `json:"lane"`
	Worker    string    `json:"worker"`
	Request   string    `json:"request"`
	Phase     string    `json:"phase"`
	StartedAt time.Time `json:"started_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type Activities struct {
	mu     sync.Mutex
	next   uint64
	active map[uint64]Activity
}

func (a *Activities) Begin(lane string, submission Submission) uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.active == nil {
		a.active = make(map[uint64]Activity)
	}
	now := time.Now()
	a.next++
	a.active[a.next] = Activity{Lane: lane, Worker: submission.Worker, Request: submission.Request,
		Phase: "waiting-seal", StartedAt: now, UpdatedAt: now}
	return a.next
}

func (a *Activities) Advance(id uint64, phase string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	entry, ok := a.active[id]
	if !ok {
		return
	}
	entry.Phase = phase
	entry.UpdatedAt = time.Now()
	a.active[id] = entry
}

func (a *Activities) End(id uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.active, id)
}

func (a *Activities) List() []Activity {
	a.mu.Lock()
	defer a.mu.Unlock()
	entries := make([]Activity, 0, len(a.active))
	for _, activity := range a.active {
		entries = append(entries, activity)
	}
	return entries
}

func Delay(ctx context.Context, millis int) error {
	if millis == 0 {
		return nil
	}
	timer := time.NewTimer(time.Duration(millis) * time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
