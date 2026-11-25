package publish

import (
	"errors"
	"regexp"
	"slices"
	"time"

	"sortferry/runwriter"
)

var (
	ErrNotFound = errors.New("not found")
	ErrConflict = errors.New("state conflict")
	ErrIdle     = errors.New("no pending build")
	ErrExpired  = errors.New("page ticket expired")
)

type Route string

const (
	Legacy    Route = "legacy"
	Segmented Route = "segmented"
)

func (r Route) Valid() bool { return r == Legacy || r == Segmented }

type Phase string

const (
	Queued     Phase = "queued"
	Running    Phase = "running"
	Ready      Phase = "ready"
	Failed     Phase = "failed"
	Published  Phase = "published"
	Superseded Phase = "superseded"
)

type Lane struct {
	Name      string    `json:"name"`
	Route     Route     `json:"route"`
	Desired   Route     `json:"desired"`
	Epoch     int64     `json:"epoch"`
	Head      int64     `json:"head"`
	PageRows  int       `json:"page_rows"`
	CreatedAt time.Time `json:"created_at"`
}

type Leaf struct {
	ID        int64                `json:"id"`
	Lane      string               `json:"lane"`
	Worker    string               `json:"worker"`
	Request   string               `json:"request"`
	InputHash string               `json:"input_hash"`
	Run       runwriter.Descriptor `json:"run"`
	IO        runwriter.IO         `json:"io"`
	SealedAt  time.Time            `json:"sealed_at"`
}

type Stage struct {
	Index     int                  `json:"index"`
	Name      string               `json:"name"`
	Inputs    int                  `json:"inputs"`
	ReadBytes int64                `json:"read_bytes"`
	Output    runwriter.Descriptor `json:"output"`
}

type Build struct {
	ID           int64                  `json:"id"`
	Lane         string                 `json:"lane"`
	Route        Route                  `json:"route"`
	Epoch        int64                  `json:"epoch"`
	Parent       int64                  `json:"parent"`
	PageRows     int                    `json:"page_rows"`
	Leaves       []int64                `json:"leaves"`
	ExpectedRows int64                  `json:"expected_rows"`
	Phase        Phase                  `json:"phase"`
	Owner        string                 `json:"owner"`
	Stages       []Stage                `json:"stages"`
	Pages        []runwriter.Descriptor `json:"pages"`
	Error        string                 `json:"error,omitempty"`
	CreatedAt    time.Time              `json:"created_at"`
	StartedAt    *time.Time             `json:"started_at,omitempty"`
	FinishedAt   *time.Time             `json:"finished_at,omitempty"`
}

type Generation struct {
	ID           int64                  `json:"id"`
	Build        int64                  `json:"build"`
	Lane         string                 `json:"lane"`
	Route        Route                  `json:"route"`
	Epoch        int64                  `json:"epoch"`
	Parent       int64                  `json:"parent"`
	Leaves       []int64                `json:"leaves"`
	ExpectedRows int64                  `json:"expected_rows"`
	Pages        []runwriter.Descriptor `json:"pages"`
	CreatedAt    time.Time              `json:"created_at"`
}

type Pin struct {
	Ticket     string    `json:"ticket"`
	Lane       string    `json:"lane"`
	Generation int64     `json:"generation"`
	ExpiresAt  time.Time `json:"expires_at"`
}

type LaneStatus struct {
	Lane
	SealedLeaves    int64   `json:"sealed_leaves"`
	SealedRows      int64   `json:"sealed_rows"`
	SealedHigh      int64   `json:"sealed_high"`
	PublishedLeaves int     `json:"published_leaves"`
	PublishedRows   int64   `json:"published_rows"`
	Unpublished     []int64 `json:"unpublished"`
}

var label = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")

func ValidLabel(s string) bool { return label.MatchString(s) }

func CollectPageIDs(pages []runwriter.Descriptor) []string {
	ids := make([]string, len(pages))
	for i, page := range pages {
		ids[i] = page.ID
	}
	return ids
}

func Difference(sealed, covered []int64) []int64 {
	index := make(map[int64]bool, len(covered))
	for _, id := range covered {
		index[id] = true
	}
	rest := make([]int64, 0)
	for _, id := range sealed {
		if !index[id] {
			rest = append(rest, id)
		}
	}
	slices.Sort(rest)
	return rest
}
