package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/openclaw/gitcrawl/internal/store"
	"strconv"
	"strings"
)

type orgFixedAudit struct {
	Return               string
	After                [4]string
	Epoch                string
	Generation, Sequence int64
	Qualified            bool
}

func (f *orgFixedHistory) checkRetained(ctx context.Context, tx *store.Store, p *orgSliceState) error {
	c, enabled, e := tx.OrgRetentionClock(ctx)
	if e != nil {
		return e
	}
	if !enabled {
		for i := 0; i < 4; i++ {
			raw, e := tx.FirstUnretainedFrontierMember(ctx, f.prefix(i), f.Attempt, f.Scope.ID, f.Scope.FullName)
			if e != nil {
				return e
			}
			if raw != "" {
				var m orgFixedMember
				if e = json.Unmarshal([]byte(raw), &m); e != nil {
					return e
				}
				return f.repairRetained(ctx, tx, p, i, m)
			}
		}
		return nil
	}
	if f.Audit.Return != f.Phase || f.Audit.Epoch != c.Epoch || f.Audit.Generation != c.Generation || (f.Audit.Sequence < c.Pruned && f.Audit.Sequence < c.Sequence) {
		f.Audit = orgFixedAudit{Return: f.Phase, Epoch: c.Epoch, Generation: c.Generation, Sequence: c.Global}
	}
	if f.Audit.Qualified && f.Audit.Sequence >= c.Sequence {
		f.Audit = orgFixedAudit{}
		return nil
	}
	f.Audit.Qualified = false
	f.Phase = "audit"
	return nil
}
func (f *orgFixedHistory) checkMemberRetention(ctx context.Context, tx *store.Store, p *orgSliceState, i int, m orgFixedMember) error {
	if m.Attempt != f.Attempt || !m.Compared {
		return nil
	}
	switch m.Outcome {
	case "full_history_applied":
		if m.LocalThreadID <= 0 {
			return errors.New("unbound positive historical native evidence")
		}
		id, e := tx.OrgWitnessThreadID(ctx, f.retained(i%2, m))
		if e != nil {
			return e
		}
		if id != m.LocalThreadID {
			return f.repairRetained(ctx, tx, p, i, m)
		}
		return tx.SetAnalyticsState(ctx, f.pkey("retention_row")+fmt.Sprintf(":%d", id), fmt.Sprintf("%d:%d", i%2, m.Member.Number))
	case "owner_excluded":
		held, e := tx.ThreadExcluded(ctx, f.Scope.FullName, m.Member.Number)
		if e != nil {
			return e
		}
		if !held {
			return f.repairRetained(ctx, tx, p, i, m)
		}
		return nil
	default:
		return errors.New("audit encountered unresolved native target")
	}
}
func (f *orgFixedHistory) auditRetainedPage(ctx context.Context, tx *store.Store, p *orgSliceState) error {
	a := &f.Audit
	if a.Return != "recorded" && a.Return != "catchup" {
		return errors.New("invalid history retention audit return phase")
	}
	c, enabled, e := tx.OrgRetentionClock(ctx)
	if e != nil {
		return e
	}
	if !enabled || c.Epoch != a.Epoch || c.Generation != a.Generation || (a.Sequence < c.Pruned && a.Sequence < c.Sequence) {
		f.Phase = a.Return
		f.Audit = orgFixedAudit{}
		return nil
	}
	for i := range a.After {
		if a.After[i] == "done" {
			continue
		}
		rows, e := tx.OrgFrontierControlPage(ctx, f.prefix(i), a.After[i], 32)
		if e != nil {
			return e
		}
		for _, row := range rows {
			var m orgFixedMember
			if e = json.Unmarshal([]byte(row.Value), &m); e != nil {
				return e
			}
			a.After[i] = row.Key
			if e = f.checkMemberRetention(ctx, tx, p, i, m); e != nil || f.Phase != "audit" {
				return e
			}
		}
		if len(rows) < 32 {
			a.After[i] = "done"
		}
		return nil
	}
	if a.Sequence >= c.Sequence {
		a.Sequence = c.Global
		a.Qualified = true
		f.Phase = a.Return
		return nil
	}
	through := min(a.Sequence+256, c.Sequence)
	events, e := tx.OrgRetentionEvents(ctx, a.Sequence, through)
	if e != nil {
		return e
	}
	for _, ev := range events {
		var targets []string
		switch ev.Family {
		case "threads":
			target, e := tx.AnalyticsState(ctx, f.pkey("retention_row")+":"+ev.Key)
			if e != nil {
				return e
			}
			if target != "" {
				targets = []string{target}
			}
		case "thread_exclusions":
			var parts []json.RawMessage
			if json.Unmarshal([]byte(ev.Key), &parts) != nil || len(parts) != 2 {
				return errors.New("invalid native exclusion event key")
			}
			var repo string
			var n int
			if json.Unmarshal(parts[0], &repo) != nil || json.Unmarshal(parts[1], &n) != nil {
				return errors.New("invalid native exclusion identity")
			}
			if strings.EqualFold(repo, f.Scope.FullName) {
				targets = []string{"0:" + strconv.Itoa(n), "1:" + strconv.Itoa(n)}
			}
		case "repositories":
			ok, e := tx.OrgRetentionRepositoryCurrent(ctx, f.Scope.FullName, f.Scope.ID, f.Scope.NodeID)
			if e != nil {
				return e
			}
			if !ok && f.Lanes[0].First+f.Lanes[1].First > 0 {
				return errors.New("native repository changed during historical retention verification")
			}
		}
		for _, target := range targets {
			ki, num, ok := strings.Cut(target, ":")
			i, e1 := strconv.Atoi(ki)
			n, e2 := strconv.Atoi(num)
			if !ok || e1 != nil || e2 != nil || i < 0 || i > 1 || n <= 0 {
				return errors.New("invalid native audit member reference")
			}
			for _, slot := range []int{i, i + 2} {
				m, e := readFrontierMember(ctx, tx, f.key(slot, n))
				if e != nil {
					return e
				}
				if e = f.checkMemberRetention(ctx, tx, p, slot, m); e != nil || f.Phase != "audit" {
					return e
				}
			}
		}
	}
	a.Sequence = through
	if a.Sequence >= c.Sequence {
		a.Sequence = c.Global
		a.Qualified = true
		f.Phase = a.Return
	}
	return nil
}
