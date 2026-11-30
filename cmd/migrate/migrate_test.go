package main

import (
	"context"
	"database/sql"
	"fmt"
	"path"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/glebziz/fs_db"
	"github.com/glebziz/fs_db/internal/model"
)

const (
	testContent1 = "11111111-1111-1111-1111-111111111111"
	testContent2 = "22222222-2222-2222-2222-222222222222"
	testContent3 = "33333333-3333-3333-3333-333333333333"

	// testMissingContent is a valid uuid with no content_file row.
	testMissingContent = "44444444-4444-4444-4444-444444444444"

	testOtherTx = "99999999-9999-9999-9999-999999999999"
)

func newTestSource(t *testing.T) (*sql.DB, *source) {
	t.Helper()

	db, err := setupSqlite(context.Background(), path.Join(t.TempDir(), "source.db"))
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })

	src, err := openSource(context.Background(), db)
	require.NoError(t, err)
	t.Cleanup(func() { src.Close() })

	return db, src
}

func newTestTarget(t *testing.T) repos {
	t.Helper()

	r, err := setupRepos(path.Join(t.TempDir(), "badger"))
	require.NoError(t, err)
	t.Cleanup(func() { r.p.Close() })

	return r
}

func insertContent(t *testing.T, db *sql.DB, id, parent string) {
	t.Helper()

	_, err := db.Exec(`insert into content_file(id, parent_path) values (?, ?)`, id, parent)
	require.NoError(t, err)
}

func insertFile(t *testing.T, db *sql.DB, key string, content any, txID, ts string) {
	t.Helper()

	_, err := db.Exec(`insert into file(key, content_id, tx_id, ts) values (?, ?, ?, ?)`,
		key, content, txID, ts)
	require.NoError(t, err)
}

func latestTarget(t *testing.T, r repos) map[string]model.File {
	t.Helper()

	files, err := r.fRepo.GetAll(context.Background())
	require.NoError(t, err)

	return latestByKey(files)
}

func TestMigration_LatestSemanticsAndDeletes(t *testing.T) {
	db, _ := newTestSource(t)
	ctx := context.Background()

	insertContent(t, db, testContent1, "/root/d1")
	insertContent(t, db, testContent2, "/root/d2")
	insertContent(t, db, testContent3, "/root/d3")

	// k1 has two versions; the newer ts wins.
	insertFile(t, db, "k1", testContent1, model.MainTxId, "2024-01-01 00:00:00")
	insertFile(t, db, "k1", testContent2, model.MainTxId, "2024-01-02 00:00:00")
	// A later row in another transaction must be ignored.
	insertFile(t, db, "k1", testContent3, testOtherTx, "2024-01-03 00:00:00")

	// k2 is a normal readable key; its content id is only reused by older rows.
	insertFile(t, db, "k2", testContent1, model.MainTxId, "2024-01-01 00:00:00")

	// k3 was deleted: content_id is null.
	insertFile(t, db, "k3", nil, model.MainTxId, "2024-01-01 00:00:00")

	// k4 points at a content id with no content_file row.
	insertFile(t, db, "k4", testMissingContent, model.MainTxId, "2024-01-01 00:00:00")

	// k5 has two rows with an equal ts; the higher autoincrement id wins.
	insertFile(t, db, "k5", testContent1, model.MainTxId, "2024-02-01 00:00:00")
	insertFile(t, db, "k5", testContent3, model.MainTxId, "2024-02-01 00:00:00")

	target := newTestTarget(t)

	rep, err := runMigration(ctx, db, target, options{BatchSize: 1, Policy: policyAbort})
	require.NoError(t, err)

	assert.EqualValues(t, 5, rep.SourceKeys)
	assert.EqualValues(t, 3, rep.SourceReadable)
	assert.EqualValues(t, 2, rep.SourceDeleted)

	latest := latestTarget(t, target)
	require.Len(t, latest, 5)

	assert.Equal(t, testContent2, latest["k1"].ContentId)
	assert.Equal(t, testContent1, latest["k2"].ContentId)
	assert.Equal(t, tombstoneID("k3"), latest["k3"].ContentId)
	assert.Equal(t, tombstoneID("k4"), latest["k4"].ContentId)
	assert.Equal(t, testContent3, latest["k5"].ContentId)

	// Deleted keys must not resolve to readable content.
	for _, key := range []string{"k3", "k4"} {
		_, err = target.cfRepo.Get(ctx, latest[key].ContentId)
		require.ErrorIs(t, err, fs_db.ErrNotFound, "key %s", key)
	}

	_, err = target.cfRepo.Get(ctx, latest["k1"].ContentId)
	require.NoError(t, err)
}

func TestMigration_BatchesAndResume(t *testing.T) {
	db, _ := newTestSource(t)
	ctx := context.Background()

	const keys = 10

	ids := make(map[string]string, keys)
	for i := range keys {
		key := fmt.Sprintf("key-%02d", i)
		ids[key] = uuid.NewString()
		insertContent(t, db, ids[key], "/root/d1")
		insertFile(t, db, key, ids[key], model.MainTxId, "2024-01-01 00:00:00")
	}

	target := newTestTarget(t)

	_, err := runMigration(ctx, db, target, options{BatchSize: 3, Policy: policyAbort})
	require.NoError(t, err)

	state, found, err := loadState(ctx, target.p)
	require.NoError(t, err)
	require.True(t, found)
	require.True(t, state.Completed)
	require.EqualValues(t, keys, state.FilesDone)

	// Rewind the durable cursor to simulate an interruption after some batches.
	state.Completed = false
	state.FilesDone = 3
	state.ContentsDone = 0
	require.NoError(t, saveState(ctx, target.p, state))

	// A source resumed with an unchanged fingerprint finishes the remaining
	// batches without corrupting data.
	rep, err := runMigration(ctx, db, target, options{BatchSize: 2, Policy: policyAbort})
	require.NoError(t, err)
	assert.EqualValues(t, keys, rep.TargetReadable)

	// Running again on a completed migration must be a no-op that still verifies.
	rep, err = runMigration(ctx, db, target, options{BatchSize: 2, Policy: policyAbort})
	require.NoError(t, err)
	assert.EqualValues(t, keys, rep.TargetReadable)

	latest := latestTarget(t, target)
	require.Len(t, latest, keys)
	for key, id := range ids {
		assert.Equal(t, id, latest[key].ContentId)
	}
}

func TestMigration_VerifyOnlyDoesNotWrite(t *testing.T) {
	db, _ := newTestSource(t)
	ctx := context.Background()

	insertContent(t, db, testContent1, "/root/d1")
	insertFile(t, db, "k1", testContent1, model.MainTxId, "2024-01-01 00:00:00")

	target := newTestTarget(t)

	_, err := runMigration(ctx, db, target, options{BatchSize: 1, Policy: policyAbort})
	require.NoError(t, err)

	// A late source row changes the fingerprint. Verify-only must not treat the
	// run as "interrupted", must report the missing key, and must not write it.
	insertContent(t, db, testContent2, "/root/d2")
	insertFile(t, db, "k2", testContent2, model.MainTxId, "2024-01-01 00:00:00")

	_, err = runMigration(ctx, db, target, options{Policy: policyAbort, VerifyOnly: true})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "verification failed")

	latest := latestTarget(t, target)
	require.Len(t, latest, 1)

	_, err = target.cfRepo.Get(ctx, testContent2)
	require.ErrorIs(t, err, fs_db.ErrNotFound)
}

func TestMigration_RejectsChangedSource(t *testing.T) {
	db, _ := newTestSource(t)
	ctx := context.Background()

	insertContent(t, db, testContent1, "/root/d1")
	insertFile(t, db, "k1", testContent1, model.MainTxId, "2024-01-01 00:00:00")

	target := newTestTarget(t)

	_, err := runMigration(ctx, db, target, options{BatchSize: 1, Policy: policyAbort})
	require.NoError(t, err)

	insertContent(t, db, testContent2, "/root/d2")
	insertFile(t, db, "k2", testContent2, model.MainTxId, "2024-01-01 00:00:00")

	_, err = runMigration(ctx, db, target, options{BatchSize: 1, Policy: policyAbort})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "changed")

	// --reset starts over against the new source state. Overwrite resolves the
	// keys that the previous run already wrote.
	rep, err := runMigration(ctx, db, target, options{
		BatchSize: 1,
		Policy:    policyOverwrite,
		Reset:     true,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 2, rep.TargetReadable)
}

func TestMigration_ConflictPolicies(t *testing.T) {
	newSource := func(t *testing.T) *sql.DB {
		db, _ := newTestSource(t)
		insertContent(t, db, testContent1, "/root/d1")
		insertContent(t, db, testContent2, "/root/d2")
		insertFile(t, db, "k1", testContent2, model.MainTxId, "2024-01-02 00:00:00")

		return db
	}

	t.Run("abort", func(t *testing.T) {
		ctx := context.Background()
		db := newSource(t)
		target := newTestTarget(t)

		require.NoError(t, target.fRepo.Set(ctx, model.File{
			Key:       "k1",
			TxId:      model.MainTxId,
			ContentId: testContent1,
		}))

		_, err := runMigration(ctx, db, target, options{BatchSize: 10, Policy: policyAbort})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "already contains")
	})

	t.Run("overwrite", func(t *testing.T) {
		ctx := context.Background()
		db := newSource(t)
		target := newTestTarget(t)

		require.NoError(t, target.fRepo.Set(ctx, model.File{
			Key:       "k1",
			TxId:      model.MainTxId,
			ContentId: testContent1,
		}))

		_, err := runMigration(ctx, db, target, options{BatchSize: 10, Policy: policyOverwrite})
		require.NoError(t, err)

		latest := latestTarget(t, target)
		assert.Equal(t, testContent2, latest["k1"].ContentId)
	})

	t.Run("keep-target", func(t *testing.T) {
		ctx := context.Background()
		db := newSource(t)
		target := newTestTarget(t)

		require.NoError(t, target.fRepo.Set(ctx, model.File{
			Key:       "k1",
			TxId:      model.MainTxId,
			ContentId: testContent1,
		}))
		require.NoError(t, target.cfRepo.Store(ctx, model.ContentFile{
			Id:     testContent1,
			Parent: "/root/keep",
		}))

		rep, err := runMigration(ctx, db, target, options{BatchSize: 10, Policy: policyKeepTarget})
		require.NoError(t, err)
		assert.EqualValues(t, 1, rep.KeptByTarget)

		latest := latestTarget(t, target)
		assert.Equal(t, testContent1, latest["k1"].ContentId)

		cf, err := target.cfRepo.Get(ctx, testContent1)
		require.NoError(t, err)
		assert.Equal(t, "/root/keep", cf.Parent)
	})
}

func TestMigration_RejectsDuplicateContentID(t *testing.T) {
	db, _ := newTestSource(t)
	ctx := context.Background()

	insertContent(t, db, testContent1, "/root/d1")
	insertFile(t, db, "k1", testContent1, model.MainTxId, "2024-01-01 00:00:00")
	insertFile(t, db, "k2", testContent1, model.MainTxId, "2024-01-01 00:00:00")

	target := newTestTarget(t)

	_, err := runMigration(ctx, db, target, options{BatchSize: 10, Policy: policyAbort})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "referenced by several latest keys")
}

func TestMigration_VerifyDetectsTampering(t *testing.T) {
	db, _ := newTestSource(t)
	ctx := context.Background()

	insertContent(t, db, testContent1, "/root/d1")
	insertFile(t, db, "k1", testContent1, model.MainTxId, "2024-01-01 00:00:00")

	target := newTestTarget(t)

	_, err := runMigration(ctx, db, target, options{BatchSize: 10, Policy: policyAbort})
	require.NoError(t, err)

	// Point the key at a content id that has no location, i.e. make it look deleted.
	require.NoError(t, target.fRepo.Set(ctx, model.File{
		Key:       "k1",
		TxId:      model.MainTxId,
		ContentId: tombstoneID("k1"),
		Seq:       1 << 40,
	}))

	_, err = runMigration(ctx, db, target, options{BatchSize: 10, Policy: policyAbort, VerifyOnly: true})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "verification failed")
}

func TestMigration_VerifyDetectsMissingContent(t *testing.T) {
	db, _ := newTestSource(t)
	ctx := context.Background()

	insertContent(t, db, testContent1, "/root/d1")
	insertFile(t, db, "k1", testContent1, model.MainTxId, "2024-01-01 00:00:00")

	target := newTestTarget(t)

	_, err := runMigration(ctx, db, target, options{BatchSize: 10, Policy: policyAbort})
	require.NoError(t, err)

	// Lose the content location; the key must no longer be reported readable.
	require.NoError(t, target.cfRepo.Delete(ctx, testContent1))

	_, err = runMigration(ctx, db, target, options{Policy: policyAbort, VerifyOnly: true})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "readable in source but not in target")
}
