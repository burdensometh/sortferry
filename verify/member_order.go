package verify

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"

	"sortferry/publish"
	"sortferry/runwriter"
	"sortferry/stableorder"
)

// ExitRef identifies one side of a member-order comparison: a published
// generation or a ready build that has not been published yet.
type ExitRef struct {
	Generation int64         `json:"generation,omitempty"`
	Build      int64         `json:"build,omitempty"`
	Route      publish.Route `json:"route"`
}

// ExitSelection asks for an exit by generation (0 selects the current head)
// or by ready build.
type ExitSelection struct {
	Generation int64
	Build      int64
}

// MemberSource names the sealed batch a record came from.
type MemberSource struct {
	Leaf    int64  `json:"leaf"`
	Worker  string `json:"worker"`
	Request string `json:"request"`
}

// OrderConflict pinpoints the first position where two exits disagree on the
// order of equal-key common members.
type OrderConflict struct {
	Key       string             `json:"key"`
	Position  int64              `json:"position"`
	Existing  stableorder.Record `json:"existing_record"`
	Candidate stableorder.Record `json:"candidate_record"`
	Sources   []MemberSource     `json:"sources"`
}

// MemberOrder compares the common members of two exits: records whose origin
// leaf is sealed into both. Equal keys must appear in batch seal order on
// both sides; the first group where that order differs is reported.
type MemberOrder struct {
	Lane         string         `json:"lane"`
	Existing     ExitRef        `json:"existing"`
	Candidate    ExitRef        `json:"candidate"`
	CommonLeaves []int64        `json:"common_leaves"`
	Members      int64          `json:"members"`
	KeyGroups    int64          `json:"key_groups"`
	Differing    int64          `json:"differing_groups"`
	Matching     bool           `json:"matching"`
	ExistingIO   int            `json:"existing_objects"`
	CandidateIO  int            `json:"candidate_objects"`
	First        *OrderConflict `json:"first_difference,omitempty"`
}

var errMembership = errors.New("common membership differs between exits")

type exitView struct {
	ref    ExitRef
	leaves []int64
	pages  []runwriter.Descriptor
}

func (a Auditor) resolveExit(ctx context.Context, lane string, sel ExitSelection) (exitView, error) {
	if sel.Build != 0 {
		if sel.Generation != 0 {
			return exitView{}, errors.New("select a generation or a build, not both")
		}
		build, err := a.Store.Build(ctx, sel.Build)
		if err != nil {
			return exitView{}, err
		}
		if build.Lane != lane {
			return exitView{}, publish.ErrNotFound
		}
		if build.Phase != publish.Ready && build.Phase != publish.Published {
			return exitView{}, fmt.Errorf("%w: build %d is %s", publish.ErrConflict, build.ID, build.Phase)
		}
		return exitView{ref: ExitRef{Build: build.ID, Route: build.Route},
			leaves: build.Leaves, pages: build.Pages}, nil
	}
	gen, err := a.Store.GenerationForLane(ctx, lane, sel.Generation)
	if err != nil {
		return exitView{}, err
	}
	return exitView{ref: ExitRef{Generation: gen.ID, Route: gen.Route},
		leaves: gen.Leaves, pages: gen.Pages}, nil
}

// MemberOrder compares the common members of the existing and candidate
// exits within an optional key window and reports the first equal-key order
// difference and the batches it came from.
func (a Auditor) MemberOrder(ctx context.Context, lane string, existing, candidate ExitSelection, low, high string) (MemberOrder, error) {
	if low != "" && high != "" && low >= high {
		return MemberOrder{}, errors.New("invalid key bounds")
	}
	left, err := a.resolveExit(ctx, lane, existing)
	if err != nil {
		return MemberOrder{}, err
	}
	right, err := a.resolveExit(ctx, lane, candidate)
	if err != nil {
		return MemberOrder{}, err
	}
	common, keep := commonLeaves(left.leaves, right.leaves)
	aRows := &memberStream{pages: &generationStream{store: a.Objects, pages: left.pages, low: low, high: high}, keep: keep}
	defer aRows.pages.close()
	bRows := &memberStream{pages: &generationStream{store: a.Objects, pages: right.pages, low: low, high: high}, keep: keep}
	defer bRows.pages.close()
	outcome, err := diffMemberOrder(ctx, aRows, bRows)
	if err != nil {
		return MemberOrder{}, err
	}
	result := MemberOrder{
		Lane: lane, Existing: left.ref, Candidate: right.ref, CommonLeaves: common,
		Members: outcome.members, KeyGroups: outcome.groups, Differing: outcome.differing,
		Matching: outcome.differing == 0, ExistingIO: aRows.pages.read, CandidateIO: bRows.pages.read,
	}
	if outcome.first != nil {
		conflict := &OrderConflict{
			Key: outcome.first.key, Position: outcome.first.position,
			Existing: outcome.first.existing, Candidate: outcome.first.candidate,
		}
		conflict.Sources, err = a.memberSources(ctx, lane,
			outcome.first.existing.Origin.Leaf, outcome.first.candidate.Origin.Leaf)
		if err != nil {
			return MemberOrder{}, err
		}
		result.First = conflict
	}
	return result, nil
}

func (a Auditor) memberSources(ctx context.Context, lane string, ids ...int64) ([]MemberSource, error) {
	seen := make(map[int64]bool, len(ids))
	unique := make([]int64, 0, len(ids))
	for _, id := range ids {
		if !seen[id] {
			seen[id] = true
			unique = append(unique, id)
		}
	}
	leaves, err := a.Store.Leaves(ctx, lane, unique)
	if err != nil {
		return nil, err
	}
	sources := make([]MemberSource, 0, len(leaves))
	for _, leaf := range leaves {
		sources = append(sources, MemberSource{Leaf: leaf.ID, Worker: leaf.Worker, Request: leaf.Request})
	}
	return sources, nil
}

func commonLeaves(a, b []int64) ([]int64, map[int64]bool) {
	inA := make(map[int64]bool, len(a))
	for _, id := range a {
		inA[id] = true
	}
	keep := make(map[int64]bool, len(b))
	common := make([]int64, 0, min(len(a), len(b)))
	for _, id := range b {
		if inA[id] && !keep[id] {
			keep[id] = true
			common = append(common, id)
		}
	}
	slices.Sort(common)
	return common, keep
}

// memberStream restricts a page stream to records originating from the kept
// leaves, so both sides of the comparison walk the same member set.
type memberStream struct {
	pages *generationStream
	keep  map[int64]bool
}

func (s *memberStream) next(ctx context.Context) (stableorder.Record, error) {
	for {
		record, err := s.pages.next(ctx)
		if err != nil {
			return record, err
		}
		if s.keep[record.Origin.Leaf] {
			return record, nil
		}
	}
}

type recordStream interface {
	next(ctx context.Context) (stableorder.Record, error)
}

// peekStream adds one-record lookahead to a recordStream.
type peekStream struct {
	ctx  context.Context
	src  recordStream
	buf  stableorder.Record
	full bool
	end  bool
}

func (s *peekStream) peek() (stableorder.Record, bool, error) {
	if s.end {
		return stableorder.Record{}, false, nil
	}
	if !s.full {
		record, err := s.src.next(s.ctx)
		if errors.Is(err, io.EOF) {
			s.end = true
			return stableorder.Record{}, false, nil
		}
		if err != nil {
			return stableorder.Record{}, false, err
		}
		s.buf, s.full = record, true
	}
	return s.buf, true, nil
}

func (s *peekStream) take() stableorder.Record {
	record := s.buf
	s.full = false
	return record
}

type memberDiff struct {
	members   int64
	groups    int64
	differing int64
	first     *firstConflict
}

type firstConflict struct {
	key       string
	position  int64
	existing  stableorder.Record
	candidate stableorder.Record
}

// diffMemberOrder walks two member streams in lockstep. Both must hold the
// same records in key order; any disagreement inside an equal-key group is an
// order difference. The first differing record position is kept.
func diffMemberOrder(ctx context.Context, a, b recordStream) (memberDiff, error) {
	left := &peekStream{ctx: ctx, src: a}
	right := &peekStream{ctx: ctx, src: b}
	var diff memberDiff
	for {
		headA, okA, err := left.peek()
		if err != nil {
			return diff, err
		}
		headB, okB, err := right.peek()
		if err != nil {
			return diff, err
		}
		if !okA || !okB {
			if okA != okB {
				return diff, errMembership
			}
			return diff, nil
		}
		if headA.Key != headB.Key {
			return diff, errMembership
		}
		key := headA.Key
		var index int64
		groupDiffers := false
		for {
			x, y := left.take(), right.take()
			if x.Origin != y.Origin {
				groupDiffers = true
				if diff.first == nil {
					diff.first = &firstConflict{key: key, position: diff.members + index,
						existing: x, candidate: y}
				}
			}
			index++
			nextA, moreA, err := left.peek()
			if err != nil {
				return diff, err
			}
			nextB, moreB, err := right.peek()
			if err != nil {
				return diff, err
			}
			inA, inB := moreA && nextA.Key == key, moreB && nextB.Key == key
			if inA != inB {
				return diff, errMembership
			}
			if !inA {
				break
			}
		}
		if groupDiffers {
			diff.differing++
		}
		diff.members += index
		diff.groups++
	}
}
