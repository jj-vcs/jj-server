// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package swarmmerge

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
)

const (
	// MinMergeArity is the smallest valid K-ary reduction fan-in.
	MinMergeArity = 2
	// MaxMergeArity is the largest valid K-ary reduction fan-in (direct 8-way octopus).
	MaxMergeArity = 8
	// DefaultMergeArity is the default K-ary merge fan-in.
	DefaultMergeArity = 4
	// MaxRebaseTurbulencePct is the upper bound for mid-flight rebase turbulence percentage.
	MaxRebaseTurbulencePct = 50
	// DefaultRebaseTurbulencePct is the default mid-flight rebase turbulence percentage.
	DefaultRebaseTurbulencePct = 25
)

// LaneTip identifies one category branch tip entering the K-ary reduction tree.
type LaneTip struct {
	Category  string `json:"category"`
	CommitOID string `json:"commit_oid,omitempty"`
}

// MergeNode defines a single K-ary merge operation inside a reduction round.
type MergeNode struct {
	NodeID       string   `json:"node_id"`
	Round        int      `json:"round"`
	Inputs       []string `json:"inputs"`
	InputCommits []string `json:"input_commits,omitempty"`
	Arity        int      `json:"arity"`
	Categories   []string `json:"categories"`
}

// ReductionRound groups parallel K-ary merge nodes that execute concurrently in one round.
type ReductionRound struct {
	Round int         `json:"round"`
	Nodes []MergeNode `json:"nodes"`
}

// ReductionPlan describes the full balanced K-ary merge tournament DAG.
type ReductionPlan struct {
	MergeArity       int              `json:"merge_arity"`
	MaxObservedArity int              `json:"max_observed_arity"`
	TotalRounds      int              `json:"total_rounds"`
	TotalMergeNodes  int              `json:"total_merge_nodes"`
	InputCount       int              `json:"input_count"`
	Rounds           []ReductionRound `json:"rounds"`
	RootNodeID       string           `json:"root_node_id"`
}

// RebaseTurbulenceOp schedules one mid-flight rebase of a lane onto the finished
// tip of another lane, after the lane has merged AfterPullIndex pulls.
type RebaseTurbulenceOp struct {
	SourceCategory  string `json:"source_category"`
	TargetCategory  string `json:"target_category"`
	AfterPullIndex  int    `json:"after_pull_index"`
	CommandTemplate string `json:"command_template"`
	Reason          string `json:"reason"`
}

type reductionItem struct {
	id         string
	commitOID  string
	categories []string
}

// BuildReductionPlan constructs a balanced, deterministic K-ary reduction DAG over laneTips
// for mergeArity in [2, 8]. Every emitted MergeNode has arity in [2, mergeArity]; for odd
// counts at k=2, a single remainder item carries directly into the next round without
// emitting a degenerate 1-input merge node.
func BuildReductionPlan(laneTips []LaneTip, mergeArity int) (ReductionPlan, error) {
	if mergeArity < MinMergeArity || mergeArity > MaxMergeArity {
		return ReductionPlan{}, fmt.Errorf("merge-arity must be in [%d, %d], got %d", MinMergeArity, MaxMergeArity, mergeArity)
	}
	if len(laneTips) == 0 {
		return ReductionPlan{}, fmt.Errorf("laneTips must contain at least 1 category tip")
	}

	items := make([]reductionItem, len(laneTips))
	for i, tip := range laneTips {
		id := strings.TrimSpace(tip.Category)
		if id == "" {
			id = fmt.Sprintf("lane-%d", i)
		}
		items[i] = reductionItem{
			id:         id,
			commitOID:  strings.TrimSpace(tip.CommitOID),
			categories: []string{id},
		}
	}

	plan := ReductionPlan{
		MergeArity: mergeArity,
		InputCount: len(laneTips),
	}
	if len(items) == 1 {
		plan.MaxObservedArity = 1
		plan.RootNodeID = items[0].id
		return plan, nil
	}

	roundNum := 0
	for len(items) > 1 {
		roundNum++
		numGroups := (len(items) + mergeArity - 1) / mergeArity
		baseSize := len(items) / numGroups
		rem := len(items) % numGroups

		var roundNodes []MergeNode
		var nextItems []reductionItem
		offset := 0
		nodeIdx := 0

		for g := range numGroups {
			sz := baseSize
			if g < rem {
				sz++
			}
			group := items[offset : offset+sz]
			offset += sz

			// Carry singletons directly to the next round rather than emitting a 1-way merge.
			if len(group) == 1 {
				nextItems = append(nextItems, group[0])
				continue
			}

			nodeID := fmt.Sprintf("r%d_m%d", roundNum, nodeIdx)
			nodeIdx++

			inputs := make([]string, len(group))
			var commits []string
			hasCommits := true
			catSet := make(map[string]struct{})
			for i, it := range group {
				inputs[i] = it.id
				if it.commitOID == "" {
					hasCommits = false
				} else {
					commits = append(commits, it.commitOID)
				}
				for _, c := range it.categories {
					catSet[c] = struct{}{}
				}
			}
			if !hasCommits {
				commits = nil
			}
			cats := slices.Sorted(maps.Keys(catSet))

			node := MergeNode{
				NodeID:       nodeID,
				Round:        roundNum,
				Inputs:       inputs,
				InputCommits: commits,
				Arity:        len(group),
				Categories:   cats,
			}
			if node.Arity > plan.MaxObservedArity {
				plan.MaxObservedArity = node.Arity
			}
			roundNodes = append(roundNodes, node)
			plan.TotalMergeNodes++
			nextItems = append(nextItems, reductionItem{
				id:         nodeID,
				categories: cats,
			})
		}

		plan.Rounds = append(plan.Rounds, ReductionRound{
			Round: roundNum,
			Nodes: roundNodes,
		})
		items = nextItems
	}

	plan.TotalRounds = len(plan.Rounds)
	plan.RootNodeID = items[0].id
	return plan, nil
}

// PlanRebaseTurbulence picks the lanes that rebase mid-flight for turbulencePct in
// [0, 50]. The lane with the most pulls is never a source, and every target is a
// lane that does not rebase, so the lane order stays acyclic.
func PlanRebaseTurbulence(lanes []CategoryLane, turbulencePct int) ([]RebaseTurbulenceOp, error) {
	if turbulencePct < 0 || turbulencePct > MaxRebaseTurbulencePct {
		return nil, fmt.Errorf("rebase-turbulence-pct must be in [0, %d], got %d", MaxRebaseTurbulencePct, turbulencePct)
	}
	if turbulencePct == 0 || len(lanes) < 2 {
		return nil, nil
	}
	sourceCount := int(math.Round(float64(len(lanes)) * float64(turbulencePct) / 100.0))
	sourceCount = min(max(sourceCount, 1), len(lanes)-1)

	order := make([]int, len(lanes))
	for i := range lanes {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int {
		return len(lanes[b].Pulls) - len(lanes[a].Pulls)
	})
	sources := order[1 : 1+sourceCount]
	targets := append([]int{order[0]}, order[1+sourceCount:]...)

	ops := make([]RebaseTurbulenceOp, 0, len(sources))
	for i, srcIdx := range sources {
		src := lanes[srcIdx]
		tgt := lanes[targets[i%len(targets)]]
		after := max(1, len(src.Pulls)/2)
		ops = append(ops, RebaseTurbulenceOp{
			SourceCategory:  src.Category,
			TargetCategory:  tgt.Category,
			AfterPullIndex:  after,
			CommandTemplate: fmt.Sprintf("jj-lite rebase -s <first merge:%s> -d <tip:%s> -d <first pull tips:%s>", src.Category, tgt.Category, src.Category),
			Reason:          fmt.Sprintf("rebase onto the finished %s lane after %d of %d pulls", tgt.Category, after, len(src.Pulls)),
		})
	}
	slices.SortFunc(ops, func(a, b RebaseTurbulenceOp) int {
		return strings.Compare(a.SourceCategory, b.SourceCategory)
	})
	return ops, nil
}
