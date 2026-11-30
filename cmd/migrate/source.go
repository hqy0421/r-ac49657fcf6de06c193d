package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/pressly/goose/v3"

	"github.com/glebziz/fs_db/internal/model"
)

const (
	fileSnapshotTable    = "fs_db_migration_files"
	contentSnapshotTable = "fs_db_migration_contents"
)

type fileRow struct {
	seq       int64
	key       string
	contentID sql.NullString
}

type contentRow struct {
	seq    int64
	id     string
	parent string
}

// source reads the legacy SQLite database. All snapshot and batch queries run
// on a single pinned connection because the snapshots are temporary tables.
type source struct {
	db   *sql.DB
	conn *sql.Conn
}

func openSource(ctx context.Context, db *sql.DB) (*source, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("get conn: %w", err)
	}

	return &source{
		db:   db,
		conn: conn,
	}, nil
}

func (s *source) Close() error {
	return s.conn.Close()
}

// Fingerprint returns a cheap description of the source state. It is stored in
// the migration state so an interrupted run cannot silently continue against a
// source database that was rewritten in the meantime.
func (s *source) Fingerprint(ctx context.Context) (string, error) {
	version, err := goose.GetDBVersionContext(ctx, s.db)
	if err != nil {
		return "", fmt.Errorf("get goose version: %w", err)
	}

	var (
		fileCount, fileMaxID          int64
		contentCount, contentMaxRowID int64
	)

	err = s.conn.QueryRowContext(ctx,
		`select coalesce(count(*), 0), coalesce(max(id), 0) from file`,
	).Scan(&fileCount, &fileMaxID)
	if err != nil {
		return "", fmt.Errorf("file fingerprint: %w", err)
	}

	err = s.conn.QueryRowContext(ctx,
		`select coalesce(count(*), 0), coalesce(max(rowid), 0) from content_file`,
	).Scan(&contentCount, &contentMaxRowID)
	if err != nil {
		return "", fmt.Errorf("content file fingerprint: %w", err)
	}

	return fmt.Sprintf(
		"goose=%d;files=%d:%d;contents=%d:%d",
		version, fileCount, fileMaxID, contentCount, contentMaxRowID,
	), nil
}

// buildFileSnapshot materialises the latest main-transaction row for every key.
//
// "Latest" follows the SQLite main-transaction semantics: order by ts
// descending and use the autoincrement id as a stable tie-breaker for equal
// timestamps. Only tx_id = MainTxId rows are considered.
func (s *source) buildFileSnapshot(ctx context.Context) (int64, error) {
	_, err := s.conn.ExecContext(ctx, `drop table if exists `+fileSnapshotTable)
	if err != nil {
		return 0, fmt.Errorf("drop file snapshot: %w", err)
	}

	_, err = s.conn.ExecContext(ctx, `create temp table `+fileSnapshotTable+` as
		select row_number() over (order by id asc) as seq, key, content_id
		from (
			select id, key, content_id,
			       row_number() over (partition by key order by ts desc, id desc) as rn
			from file
			where tx_id = ?
		)
		where rn = 1`, model.MainTxId)
	if err != nil {
		return 0, fmt.Errorf("create file snapshot: %w", err)
	}

	return s.snapshotCount(ctx, fileSnapshotTable)
}

func (s *source) fileBatch(ctx context.Context, after int64, limit int) ([]fileRow, error) {
	rows, err := s.conn.QueryContext(ctx, `select seq, key, content_id
		from `+fileSnapshotTable+`
		where seq > ?
		order by seq asc
		limit ?`, after, limit)
	if err != nil {
		return nil, fmt.Errorf("query file batch: %w", err)
	}
	defer rows.Close()

	result := make([]fileRow, 0, limit)
	for rows.Next() {
		var row fileRow
		err = rows.Scan(&row.seq, &row.key, &row.contentID)
		if err != nil {
			return nil, fmt.Errorf("scan file batch: %w", err)
		}

		result = append(result, row)
	}

	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("file batch rows: %w", err)
	}

	return result, nil
}

// DuplicateContentID returns a content id that is referenced by more than one
// readable latest key. The badger file repository addresses records by content
// id, so such a source cannot be represented without losing data. Keys whose
// content id has no content_file row are tombstones and are not considered.
func (s *source) DuplicateContentID(ctx context.Context) (string, error) {
	var id string
	err := s.conn.QueryRowContext(ctx, `select f.content_id
		from `+fileSnapshotTable+` f
		join content_file cf on cf.id = f.content_id
		where f.content_id is not null
		group by f.content_id
		having count(*) > 1
		limit 1`).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	} else if err != nil {
		return "", fmt.Errorf("query duplicate content id: %w", err)
	}

	return id, nil
}

func (s *source) buildContentSnapshot(ctx context.Context) (int64, error) {
	_, err := s.conn.ExecContext(ctx, `drop table if exists `+contentSnapshotTable)
	if err != nil {
		return 0, fmt.Errorf("drop content snapshot: %w", err)
	}

	_, err = s.conn.ExecContext(ctx, `create temp table `+contentSnapshotTable+` as
		select row_number() over (order by id asc) as seq, id, parent_path
		from content_file`)
	if err != nil {
		return 0, fmt.Errorf("create content snapshot: %w", err)
	}

	return s.snapshotCount(ctx, contentSnapshotTable)
}

func (s *source) contentBatch(ctx context.Context, after int64, limit int) ([]contentRow, error) {
	rows, err := s.conn.QueryContext(ctx, `select seq, id, parent_path
		from `+contentSnapshotTable+`
		where seq > ?
		order by seq asc
		limit ?`, after, limit)
	if err != nil {
		return nil, fmt.Errorf("query content batch: %w", err)
	}
	defer rows.Close()

	result := make([]contentRow, 0, limit)
	for rows.Next() {
		var row contentRow
		err = rows.Scan(&row.seq, &row.id, &row.parent)
		if err != nil {
			return nil, fmt.Errorf("scan content batch: %w", err)
		}

		result = append(result, row)
	}

	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("content batch rows: %w", err)
	}

	return result, nil
}

// contentParentsAll returns all content locations in the source.
func (s *source) contentParentsAll(ctx context.Context) (map[string]string, error) {
	rows, err := s.conn.QueryContext(ctx, `select id, parent_path from content_file`)
	if err != nil {
		return nil, fmt.Errorf("query content parents: %w", err)
	}
	defer rows.Close()

	parents := make(map[string]string)
	for rows.Next() {
		var (
			id, parent string
		)
		err = rows.Scan(&id, &parent)
		if err != nil {
			return nil, fmt.Errorf("scan content parent: %w", err)
		}

		parents[id] = parent
	}

	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("content parent rows: %w", err)
	}

	return parents, nil
}

func (s *source) snapshotCount(ctx context.Context, table string) (int64, error) {
	var count int64
	err := s.conn.QueryRowContext(ctx,
		`select coalesce(max(seq), 0) from `+table,
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("snapshot count: %w", err)
	}

	return count, nil
}
