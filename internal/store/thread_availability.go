package store

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"time"
)

type threadView struct {
	include  bool
	reasons  map[int64]string
	excluded string
}

type AvailabilityCandidate struct {
	ID       int64
	GitHubID string
	Number   int
}

func (s *Store) AvailabilityCandidates(ctx context.Context, repoID int64) ([]AvailabilityCandidate, error) {
	rows, err := s.q().QueryContext(ctx, `select id,github_id,number from threads where repo_id=? and state='open' order by number`, repoID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var candidates []AvailabilityCandidate
	for rows.Next() {
		var candidate AvailabilityCandidate
		if err := rows.Scan(&candidate.ID, &candidate.GitHubID, &candidate.Number); err != nil {
			return nil, err
		}
		candidates = append(candidates, candidate)
	}
	return candidates, rows.Err()
}

func (s *Store) WithUnavailable() *Store {
	view := *s
	view.includeUnavailable = true
	return &view
}

func (s *Store) threadView(ctx context.Context, repoID int64) (threadView, error) {
	view := threadView{include: s.includeUnavailable}
	native := s.hasTable(ctx, "sync_attempt_failures")
	var query string
	switch {
	case native:
		query = `select t.id, f.error_class, f.last_seen_at
			from sync_attempt_failures f join threads t on t.repo_id=f.repo_id and t.number=f.number
			where f.operation='availability' and f.resolved_at is null
			and (f.thread_id is null or f.thread_id=t.id)
			and f.error_class in ('transferred','deleted','unreadable')`
	case s.hasTable(ctx, "portable_thread_availability"):
		query = `select t.id, f.reason, '' from portable_thread_availability f
			join threads t on t.id=f.thread_id where f.reason in ('transferred','deleted','unreadable')`
	default:
		return view, nil
	}
	var args []any
	if repoID != 0 {
		query += " and t.repo_id=?"
		args = append(args, repoID)
	}
	if native {
		query += " order by f.id"
	}
	rows, err := s.q().QueryContext(ctx, query, args...)
	if err != nil {
		return view, err
	}
	defer rows.Close()
	latest := map[int64]time.Time{}
	view.reasons = map[int64]string{}
	var ids []string
	for rows.Next() {
		var id int64
		var reason, stamp string
		if err := rows.Scan(&id, &reason, &stamp); err != nil {
			return view, err
		}
		at, _ := time.Parse(time.RFC3339Nano, stamp)
		if prev, exists := latest[id]; !exists {
			ids = append(ids, strconv.FormatInt(id, 10))
		} else if at.Before(prev) {
			continue
		}
		latest[id] = at
		view.reasons[id] = reason
	}
	if len(ids) > 0 && !view.include {
		slices.Sort(ids)
		view.excluded = "(" + strings.Join(ids, ",") + ")"
	}
	return view, rows.Err()
}

func (s *Store) ThreadAvailability(ctx context.Context, repoID int64) (map[int64]string, error) {
	view, err := s.WithUnavailable().threadView(ctx, repoID)
	return view.reasons, err
}

func (v threadView) filter(column string) string {
	if v.excluded == "" {
		return ""
	}
	return " and " + column + " not in " + v.excluded
}

func (v threadView) annotate(threads []Thread) []Thread {
	for i := range threads {
		threads[i].Availability = v.reasons[threads[i].ID]
	}
	return threads
}

func (v threadView) representative(summary *ClusterSummary) {
	reason := v.reasons[summary.RepresentativeThreadID]
	if reason == "" {
		return
	}
	if v.include {
		summary.RepresentativeAvailability = reason
		return
	}
	summary.RepresentativeThreadID = 0
	summary.RepresentativeNumber = 0
	summary.RepresentativeKind = ""
	summary.RepresentativeTitle = ""
	summary.Title = ""
}

func (s *Store) preservePortableAvailability(ctx context.Context) error {
	view, err := s.threadView(ctx, 0)
	if err != nil || len(view.reasons) == 0 {
		return err
	}
	return s.WithTx(ctx, func(tx *Store) error {
		if _, err := tx.q().ExecContext(ctx, `create table if not exists portable_thread_availability(thread_id integer primary key, reason text not null)`); err != nil {
			return err
		}
		for id, reason := range view.reasons {
			if _, err := tx.q().ExecContext(ctx, `insert or replace into portable_thread_availability(thread_id,reason) values(?,?)`, id, reason); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) importPortableAvailability(ctx context.Context) error {
	if !s.hasTable(ctx, "portable_thread_availability") {
		return nil
	}
	return s.WithTx(ctx, func(tx *Store) error {
		if _, err := tx.q().ExecContext(ctx, `
			insert into sync_attempt_failures(repo_id,thread_id,number,operation,error_class,error_message,first_seen_at,last_seen_at)
			select t.repo_id,t.id,t.number,'availability',p.reason,'','',''
			from portable_thread_availability p join threads t on t.id=p.thread_id
			where p.reason in ('transferred','deleted','unreadable')
			and not exists (select 1 from sync_attempt_failures f where f.repo_id=t.repo_id and f.number=t.number and f.operation='availability')`); err != nil {
			return err
		}
		_, err := tx.q().ExecContext(ctx, `drop table portable_thread_availability`)
		return err
	})
}
