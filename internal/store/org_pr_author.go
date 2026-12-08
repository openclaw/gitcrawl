package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"modernc.org/sqlite"
	"sort"
	"strconv"
	"time"
)

// Historical RoboClaw PRs can have an independently hydrated author on the
// provider node. Only this parent-owned supplement enters the public mirror.
const prAuthorPrefix = "org_pr_author_identity_v1:"
const prAuthorTrack = "org_pr_author_track_v1:"
const prAuthorCursor = "org_pr_author_cursor_v1"

type prAuthorPosition struct {
	Epoch                                    string
	Generation, Cookie, Through, After, High int64
	TrackAfter                               string
	Baseline                                 bool
}

type prAuthorWitness struct {
	Repository string `json:"repository_id"`
	Thread     string `json:"thread_id"`
	Node       string `json:"thread_node_id"`
	Actor      string `json:"actor_node_id"`
	Login      string `json:"actor_login"`
	Type       string `json:"actor_type"`
	Observed   string `json:"observed_at"`
}

func (s *Store) putReaderTransferState(ctx context.Context, key, value string) error {
	if value == "" {
		_, err := s.q().ExecContext(ctx, "delete from analytics_collection_state where name=?", key)
		return err
	}
	_, err := s.q().ExecContext(ctx, `insert into analytics_collection_state(name,value,updated_at) values(?,?,?) on conflict(name) do update set value=excluded.value,updated_at=excluded.updated_at where value is not excluded.value`, key, value, time.Now().UTC().Format(time.RFC3339Nano))
	return err
}

func (s *Store) putPRAuthorWitness(ctx context.Context, repo, thread, value string) error {
	return s.putReaderWitness(ctx, prAuthorPrefix+repo+":"+thread, value)
}

// V4's installed state triggers enroll three namespaces. Extend this native
// owner's published keys within the current transaction, without rearming
// the existing subscriptions or exposing private cursor and binding records.
func (s *Store) putReaderWitness(ctx context.Context, key, value string) error {
	old, err := s.AnalyticsState(ctx, key)
	if err != nil || old == value {
		return err
	}
	if err = s.putReaderTransferState(ctx, key, value); err != nil {
		return err
	}
	active, err := s.readerWitnessJournalSupported(ctx)
	if err != nil {
		return err
	}
	if value == "" && !active {
		// A supported contract removal/downgrade has already interrupted its
		// subscriber cursor. Owner-directed purges must still erase this row.
		return nil
	}
	op := 2
	if value == "" {
		op = 3
	} else if old == "" {
		op = 1
	}
	// The normal log retention trigger runs on this insertion too. A failure
	// of any step aborts the enclosing transaction along with the source row.
	var seq int64
	if err = s.q().QueryRowContext(ctx, `update change_contract_sequence set value=value+1 where id=1
		and exists(select 1 from change_contract_state where id=1 and contract_version=4)
		and exists(select 1 from change_contract_tables where table_id=50 and table_name='analytics_collection_state' and mode='rows') returning value`).Scan(&seq); err != nil {
		return err
	}
	if _, err = s.q().ExecContext(ctx, "insert into change_contract_log(seq,table_id,op,row_key) values(?,50,?,?)", seq, op, key); err != nil {
		return err
	}
	_, err = s.q().ExecContext(ctx, "update change_contract_tables set last_seq=? where table_id=50", seq)
	return err
}

// Read only the exact retained PR and its own independently observed node.
// An unknown author, contradictory identity, deletion or withdrawal clears an
// earlier witness. The private binding lets late evidence finish a known PR.
type prAuthorScope struct {
	org        string
	orgID      int64
	generation string
	approved   map[int64]bool
}

func (s *Store) reconcilePRAuthor(ctx context.Context, id int64, scope *prAuthorScope) error {
	thread := strconv.FormatInt(id, 10)
	binding := prAuthorTrack + thread
	previous, err := s.AnalyticsState(ctx, binding)
	if err != nil {
		return err
	}
	var repo, node, actor, login, kind, at string
	var localRepo int64
	var repoNode, full string
	var parentMatchesRepo bool
	err = s.q().QueryRowContext(ctx, `with p as materialized (
 select r.id local_repo,r.github_repo_id repo,r.full_name,case when json_valid(r.raw_json) then json_extract(r.raw_json,'$.node_id') end repo_node,t.author_login login,t.author_type actor_type,t.number,
  case when json_valid(r.raw_json) then (coalesce(json_extract(t.raw_json,'$._graphql.repository.nameWithOwner'),r.full_name)=r.full_name
  and (json_extract(t.raw_json,'$._graphql.repository.id') is null or json_extract(t.raw_json,'$._graphql.repository.id')=json_extract(r.raw_json,'$.node_id'))) else 0 end parent_repo_ok,
  coalesce(json_extract(t.raw_json,'$.node_id'),json_extract(t.raw_json,'$._graphql.id')) node
 from threads t join repositories r on r.id=t.repo_id where t.id=? and t.kind='pull_request'
  and t.author_login='roboclaw-bot' collate nocase and t.author_type='User' collate nocase and json_valid(t.raw_json)
  and coalesce(json_extract(t.raw_json,'$.user.login'),t.author_login)=t.author_login collate nocase
  and coalesce(json_extract(t.raw_json,'$._graphql.author.login'),t.author_login)=t.author_login collate nocase
  and coalesce(json_extract(t.raw_json,'$.user.type'),t.author_type)=t.author_type collate nocase
  and coalesce(json_extract(t.raw_json,'$._graphql.author.__typename'),t.author_type)=t.author_type collate nocase
  and coalesce(json_extract(t.raw_json,'$.user.node_id'),json_extract(t.raw_json,'$._graphql.author.id'),json_extract(t.raw_json,'$.user.id')) is null
  and (json_extract(t.raw_json,'$.node_id') is null or json_extract(t.raw_json,'$._graphql.id') is null or json_extract(t.raw_json,'$.node_id')=json_extract(t.raw_json,'$._graphql.id'))
 ) select coalesce(p.repo,''),p.node,coalesce(e.actor_node_id,''),coalesce(e.login,''),coalesce(e.actor_type,''),coalesce(e.observed_at,''),
 p.local_repo,coalesce(p.repo_node,''),p.full_name,coalesce(p.parent_repo_ok,0)
 from p left join actor_identity_evidence e on e.node_id=p.node and e.login=p.login collate nocase and e.actor_type=p.actor_type collate nocase
 and e.actor_node_id='U_kgDOEmxAmg' and json_valid(e.raw_json) and e.raw_json->>'id'=p.node and e.raw_json->>'__typename'='PullRequest'
 and e.raw_json->>'$.author.id'=e.actor_node_id and e.raw_json->>'$.author.login'=e.login collate nocase and e.raw_json->>'$.author.__typename'=e.actor_type
 and (json_type(e.raw_json,'$.repository') is null or (
  e.raw_json->>'$.repository.id'=p.repo_node and e.raw_json->>'$.repository.nameWithOwner'=p.full_name
  and json_type(e.raw_json,'$.repository.isPrivate')='false' and e.raw_json->>'$.repository.visibility'='PUBLIC'))
 where coalesce(p.node,'')!='' and not exists(select 1 from thread_excluded_nodes where node_id=p.node)
 and not exists(select 1 from thread_exclusions x where (x.repository=lower(p.full_name) and x.number=p.number) or x.original_thread_id=?)`, id, id).Scan(&repo, &node, &actor, &login, &kind, &at, &localRepo, &repoNode, &full, &parentMatchesRepo)
	if err != nil && err != sql.ErrNoRows {
		return err
	}
	if err != sql.ErrNoRows && !orgCodePositiveID(repo) {
		repo = "?"
	}
	if orgCodePositiveID(previous) && previous != repo {
		if err = s.putPRAuthorWitness(ctx, previous, thread, ""); err != nil {
			return err
		}
	}
	if previous != repo {
		if err = s.putReaderTransferState(ctx, binding, repo); err != nil {
			return err
		}
	}
	if !orgCodePositiveID(repo) {
		return nil
	}
	value := ""
	stamp, clockErr := time.Parse(time.RFC3339Nano, at)
	if parentMatchesRepo && scope.generation != "" && actor != "" && clockErr == nil && !stamp.After(time.Now()) {
		approved, checked := scope.approved[localRepo]
		if !checked {
			authority := OrgCodeReceipt{OrgLogin: scope.org, OrgID: strconv.FormatInt(scope.orgID, 10), RepoID: localRepo, GitHubRepoID: repo, NodeID: repoNode, FullName: full, SourceTime: at}
			generation, _, gate := s.checkOrgCodeAuthority(ctx, authority, time.Now())
			var storage *sqlite.Error
			if gate != nil && (ctx.Err() != nil || errors.As(gate, &storage)) {
				return gate
			}
			approved = gate == nil && generation == scope.generation
			scope.approved[localRepo] = approved
		}
		if !approved {
			return s.putPRAuthorWitness(ctx, repo, thread, "")
		}
		b, err := json.Marshal(prAuthorWitness{repo, thread, node, actor, login, kind, at})
		if err != nil {
			return err
		}
		value = string(b)
	}
	return s.putPRAuthorWitness(ctx, repo, thread, value)
}

// Advance a bounded local transfer under the existing native owner. Baseline
// visits indexed ranges once. Thereafter the native journal selects changed
// parents, and a small rotation catches late or corrected actor evidence.
var ErrPRAuthorUnsupported = errors.New("native PR author transfer requires the v4 history journal")

func (s *Store) readerWitnessJournalSupported(ctx context.Context) (bool, error) {
	version, err := checkedChangeContractVersion(ctx, s.q())
	return version == ChangeContractVersionHistory, err
}

func (s *Store) AdvancePRAuthorWitnesses(ctx context.Context, org string, orgID int64, generationPin string, pageSize int) (bool, error) {
	pageSize = max(1, min(pageSize, 16))
	var more bool
	err := s.WithTx(ctx, func(tx *Store) error {
		supported, supportErr := tx.readerWitnessJournalSupported(ctx)
		if supportErr != nil {
			return supportErr
		}
		if !supported {
			return ErrPRAuthorUnsupported
		}
		scope := prAuthorScope{org: org, orgID: orgID, generation: generationPin, approved: make(map[int64]bool)}
		var epoch string
		var generation, head, pruned int64
		if err := tx.q().QueryRowContext(ctx, `select epoch,generation,value,pruned_through from change_contract_state join change_contract_sequence using(id) where id=1 and contract_version=4`).Scan(&epoch, &generation, &head, &pruned); err != nil {
			return err
		}
		cookie, err := tx.inboxCookie(ctx)
		if err != nil {
			return err
		}
		val, err := tx.AnalyticsState(ctx, prAuthorCursor)
		if err != nil {
			return err
		}
		var p prAuthorPosition
		ready, err := tx.actorSeedJournalReady(ctx)
		if err != nil {
			return err
		}
		if !ready {
			return tx.putReaderTransferState(ctx, prAuthorCursor, "")
		}
		valid := json.Unmarshal([]byte(val), &p) == nil && p.Epoch == epoch && p.Generation == generation && p.Cookie == cookie && p.Through >= pruned && p.Through <= head && p.After >= 0 && p.After <= p.High
		if valid && !p.Baseline && p.Through < head {
			end := min(head, p.Through+2048)
			var entries int64
			if err = tx.q().QueryRowContext(ctx, "select count(*) from change_contract_log where seq>? and seq<=?", p.Through, end).Scan(&entries); err != nil {
				return err
			}
			valid = entries == end-p.Through
		}
		if !valid {
			p = prAuthorPosition{Epoch: epoch, Generation: generation, Cookie: cookie, Through: head, Baseline: true}
			if err = tx.q().QueryRowContext(ctx, "select coalesce(max(id),0) from threads").Scan(&p.High); err != nil {
				return err
			}
		}
		ids := map[int64]bool{}
		if p.Baseline {
			var next int64
			if err = tx.q().QueryRowContext(ctx, `select coalesce(max(id),0) from (select id from threads where id>? and id<=? order by id limit ?)`, p.After, p.High, pageSize*64).Scan(&next); err != nil {
				return err
			}
			if next > 0 {
				rows, err := tx.q().QueryContext(ctx, `select id from threads where id>? and id<=? and kind='pull_request' and author_login='roboclaw-bot' collate nocase order by id limit ?`, p.After, next, pageSize)
				if err != nil {
					return err
				}
				if last, count, readErr := collectPRAuthorIDs(rows, ids, false); readErr != nil {
					return readErr
				} else if count == pageSize {
					next = last
				}
			}
			p.After = next
			p.Baseline = next > 0 && next < p.High
		} else {
			end := min(head, p.Through+2048)
			rows, err := tx.q().QueryContext(ctx, `select l.seq,cast(l.row_key as integer) from change_contract_log l
    left join threads t on t.id=cast(l.row_key as integer) where l.seq>? and l.seq<=? and l.table_id=2
    and ((t.kind='pull_request' and t.author_login='roboclaw-bot' collate nocase)
    or exists(select 1 from analytics_collection_state where name=?||l.row_key)) order by l.seq limit ?`, p.Through, end, prAuthorTrack, pageSize)
			if err != nil {
				return err
			}
			if last, count, readErr := collectPRAuthorIDs(rows, ids, true); readErr != nil {
				return readErr
			} else if count == pageSize {
				end = last
			}
			p.Through = end
		}
		// A bounded indexed pass over unresolved/previously published PRs also
		// removes a witness whose source grant, author evidence, or parent changed.
		rows, err := tx.q().QueryContext(ctx, `select name from analytics_collection_state where name glob 'org_pr_author_track_v1:*' and name>? order by name limit ?`, p.TrackAfter, max(1, pageSize/2))
		if err != nil {
			return err
		}
		count := 0
		for rows.Next() {
			var key string
			if err = rows.Scan(&key); err != nil {
				rows.Close()
				return err
			}
			id, err := strconv.ParseInt(key[len(prAuthorTrack):], 10, 64)
			if err != nil {
				rows.Close()
				return err
			}
			ids[id] = true
			p.TrackAfter = key
			count++
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if count < max(1, pageSize/2) {
			p.TrackAfter = ""
		}
		ordered := make([]int64, 0, len(ids))
		for id := range ids {
			ordered = append(ordered, id)
		}
		sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
		for _, id := range ordered {
			if err = tx.reconcilePRAuthor(ctx, id, &scope); err != nil {
				return err
			}
		}
		more = p.Baseline || p.Through < head
		encoded, err := json.Marshal(p)
		if err != nil {
			return err
		}
		return tx.putReaderTransferState(ctx, prAuthorCursor, string(encoded))
	})
	return more, err
}

func collectPRAuthorIDs(rows *sql.Rows, ids map[int64]bool, journal bool) (last int64, count int, err error) {
	defer rows.Close()
	for rows.Next() {
		var id int64
		if journal {
			err = rows.Scan(&last, &id)
		} else {
			err = rows.Scan(&id)
			last = id
		}
		if err != nil {
			return 0, 0, err
		}
		count++
		ids[id] = true
	}
	return last, count, rows.Err()
}
