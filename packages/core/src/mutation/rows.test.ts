import { describe, expect, it } from 'vitest';
import { RecordId } from 'surrealdb';
import { joaat, SPLICE_BASE } from './text-splice';
import * as rows from './rows';

const rid = (t: string, i: string) => new RecordId(t, i);

describe('stored ids', () => {
  it('strips ⟨⟩ escaping and reads the timestamp prefix', () => {
    expect(rows.parseStoredRecordId('_00_pending_mutations:⟨1700000000000_0001_tab⟩')).toEqual(
      rid('_00_pending_mutations', '1700000000000_0001_tab')
    );
    expect(rows.storedIdString(rid('_00_pending_mutations', 'x'))).toBe('_00_pending_mutations:x');
    expect(rows.storedIdString('_00_pending_mutations:⟨x⟩')).toBe('_00_pending_mutations:x');
    expect(rows.createdAtFromId('_00_pending_mutations:⟨1700000000000_0001_tab⟩')).toBe(1700000000000);
    expect(rows.createdAtFromId('1700000000000_0001_tab')).toBe(1700000000000);
    expect(rows.createdAtFromId('_00_pending_mutations:abc')).toBeNull();
  });
});

describe('parsePendingRow', () => {
  it('reads v2 rows', () => {
    const row = rows.parsePendingRow({
      id: '_00_pending_mutations:⟨1700000000000_0001_tab⟩',
      mutationType: 'update',
      recordId: 'thing:1',
      tableName: 'thing',
      data: { a: 1 },
      beforeRecord: { id: 'thing:1', a: 0 },
      createdAt: 5,
      v: 2,
    });
    expect(row).toEqual({
      id: '_00_pending_mutations:1700000000000_0001_tab',
      mutationType: 'update',
      recordId: 'thing:1',
      tableName: 'thing',
      data: { a: 1 },
      beforeRecord: { id: 'thing:1', a: 0 },
      createdAt: 5,
      v: 2,
    });
  });
  it('tolerates legacy rows and rejects unreplayable ones', () => {
    const legacy = rows.parsePendingRow({
      id: '_00_pending_mutations:1700000000000_0001_tab',
      mutationType: 'delete',
      recordId: rid('thing', '1'),
    });
    expect(legacy).toMatchObject({ tableName: 'thing', createdAt: 1700000000000, v: 1, beforeRecord: undefined });
    expect(rows.parsePendingRow({ id: '_00_pending_mutations:1', mutationType: 'create', recordId: 'thing:1' })).toBeNull();
    expect(rows.parsePendingRow({ id: '_00_pending_mutations:abc', mutationType: 'delete', recordId: 'thing:1' })!.createdAt).toBe(0);
    expect(rows.parsePendingRow(null)).toBeNull();
    expect(rows.parsePendingRow({ mutationType: 'bogus', recordId: 'x' })).toBeNull();
    expect(rows.parsePendingRow({ mutationType: 'delete', recordId: 5 })).toBeNull();
    expect(rows.toOutboxItem(legacy!)).toEqual({
      id: legacy!.id,
      type: 'delete',
      recordId: 'thing:1',
      table: 'thing',
      status: 'pending',
      ackedAt: null,
      attempts: 0,
      // A row read back from the store may have been sent by a session that died.
      inDoubt: true,
    });
    expect(rows.loadPendingRows()).toBe('SELECT * FROM _00_pending_mutations ORDER BY id ASC');
    expect(rows.loadFailedRows()).toBe('SELECT * FROM _00_failed_mutations ORDER BY failedAt ASC');
  });
});

describe('local write transactions', () => {
  const base = { recordId: rid('thing', '1'), mutationId: rid('_00_pending_mutations', 'm'), table: 'thing', now: 7 };
  it('create: row + v2 outbox entry, result index 0', () => {
    const { query, vars } = rows.planCreateTx({ ...base, data: { a: 1, b: 'x' } });
    expect(query.sql).toBe(
      "BEGIN TRANSACTION;\nCREATE ONLY $id SET a = $data_a, b = $data_b;CREATE ONLY $mid SET mutationType = 'create', recordId = $id, tableName = $table, createdAt = $createdAt, v = 2, data = $data;\nCOMMIT TRANSACTION;"
    );
    expect(vars).toEqual({ id: base.recordId, mid: base.mutationId, table: 'thing', createdAt: 7, data: { a: 1, b: 'x' }, data_a: 1, data_b: 'x' });
    expect(query.extract([null, 'row', 'outbox'])).toBe('row');
    expect(rows.planCreateTx(base).vars.data).toEqual({});
  });
  it('update: rv bump, merge, outbox with beforeRecord, RETURN target', () => {
    const { query, vars } = rows.planUpdateTx({ ...base, data: { a: 2 }, before: { id: 'thing:1', a: 1 } });
    expect(query.sql).toContain('UPDATE $id SET _00_rv += 1;LET $updated = (UPDATE ONLY $id MERGE $data);');
    expect(query.sql).toContain("mutationType = 'update', recordId = $id, tableName = $table, createdAt = $createdAt, v = 2, data = $data, beforeRecord = $before;RETURN {target: $updated}");
    expect(vars.before).toEqual({ id: 'thing:1', a: 1 });
    expect(rows.planUpdateTx(base).vars).toMatchObject({ data: {}, before: null });
  });
  it('delete: DELETE + outbox with beforeRecord', () => {
    const { query, vars } = rows.planDeleteTx({ ...base, before: { id: 'thing:1' } });
    expect(query.sql).toBe(
      "BEGIN TRANSACTION;\nDELETE $id;CREATE ONLY $mid SET mutationType = 'delete', recordId = $id, tableName = $table, createdAt = $createdAt, v = 2, beforeRecord = $before;\nCOMMIT TRANSACTION;"
    );
    expect(vars.before).toEqual({ id: 'thing:1' });
    expect(rows.planDeleteTx(base).vars.before).toBeNull();
  });
});

describe('debounced update transactions', () => {
  it('local-only update and deferred outbox row', () => {
    const local = rows.planLocalOnlyUpdateTx({ recordId: rid('thing', '1'), data: { a: 1 } });
    expect(local.query.sql).toBe('BEGIN TRANSACTION;\nUPDATE $id SET _00_rv += 1;LET $updated = (UPDATE ONLY $id MERGE $data);RETURN {target: $updated};\nCOMMIT TRANSACTION;');
    expect(local.query.extract([null, 1, 2, { target: 'x' }])).toEqual({ target: 'x' });
    const deferred = rows.planDeferredOutboxRowTx({ recordId: rid('thing', '1'), mutationId: rid('_00_pending_mutations', 'm'), table: 'thing', data: { a: 1 }, before: { a: 0 }, now: 3 });
    expect(deferred.query.sql).toBe("BEGIN TRANSACTION;\nCREATE ONLY $mid SET mutationType = 'update', recordId = $id, tableName = $table, createdAt = $createdAt, v = 2, data = $data, beforeRecord = $before;\nCOMMIT TRANSACTION;");
    expect(rows.planDeferredOutboxRowTx({ recordId: rid('thing', '1'), mutationId: rid('_00_pending_mutations', 'm'), table: 'thing', now: 3 }).vars).toMatchObject({ data: {}, before: null });
  });

  it('with a mirror: the patch is upserted beside the row, and the flush moves it in one transaction', () => {
    const wrow = { recordId: rid('thing', '1'), tableName: 'thing', data: { a: 1, b: 2 }, beforeRecord: null, flushBy: 9 };
    const local = rows.planLocalOnlyUpdateTx({ recordId: rid('thing', '1'), data: { b: 2 }, mirror: { id: rid('_00_pending_writes', 'w'), row: wrow } });
    expect(local.query.sql).toBe(
      'BEGIN TRANSACTION;\nUPDATE $id SET _00_rv += 1;LET $updated = (UPDATE ONLY $id MERGE $data);UPSERT ONLY $wid REPLACE $wrow;RETURN {target: $updated};\nCOMMIT TRANSACTION;'
    );
    expect(local.vars).toEqual({ id: rid('thing', '1'), data: { b: 2 }, wid: rid('_00_pending_writes', 'w'), wrow });
    expect(local.query.extract([null, 1, 2, 3, { target: 'x' }])).toEqual({ target: 'x' });
    const moved = rows.planDeferredOutboxRowTx({ recordId: rid('thing', '1'), mutationId: rid('_00_pending_mutations', 'm'), table: 'thing', data: { a: 1 }, now: 3, mirrorId: rid('_00_pending_writes', 'w') });
    expect(moved.query.sql).toContain('beforeRecord = $before;DELETE $wid;\nCOMMIT');
    expect(moved.vars.wid).toEqual(rid('_00_pending_writes', 'w'));
  });

  it('pending write ids and rows', () => {
    expect(rows.pendingWriteId('_00_pending_mutations:0000000000001_0001_tab')).toBe('_00_pending_writes:0000000000001_0001_tab');
    expect(rows.pendingWriteId('mutation-1')).toBe('_00_pending_writes:mutation-1');
    expect(rows.parsePendingWriteRow({ id: '_00_pending_writes:⟨w-1⟩', recordId: rid('thing', '1'), data: { a: 1 }, beforeRecord: { a: 0 }, flushBy: 5 })).toEqual({
      id: '_00_pending_writes:w-1',
      recordId: 'thing:1',
      tableName: 'thing',
      data: { a: 1 },
      beforeRecord: { a: 0 },
      flushBy: 5,
    });
    expect(rows.parsePendingWriteRow({ id: 'w', recordId: 'thing:1', tableName: 'thing', data: {} })).toMatchObject({ beforeRecord: null, flushBy: 0 });
    expect(rows.parsePendingWriteRow({ id: 'w', recordId: 'thing:1' })).toBeNull();
    expect(rows.parsePendingWriteRow({ id: 'w', data: {} })).toBeNull();
    expect(rows.parsePendingWriteRow('junk')).toBeNull();
  });
});

describe('remoteBatch', () => {
  it('one statement per row, indexed vars, mixed types', () => {
    const { sql, vars } = rows.remoteBatch([
      { id: 'm1', mutationType: 'create', recordId: 'thing:1', tableName: 'thing', data: { a: 1 }, createdAt: 0, v: 2 },
      { id: 'm2', mutationType: 'update', recordId: 'thing:2', tableName: 'thing', data: { b: 2 }, createdAt: 0, v: 2 },
      { id: 'm3', mutationType: 'delete', recordId: 'thing:3', tableName: 'thing', createdAt: 0, v: 2 },
      { id: 'm4', mutationType: 'update', recordId: 'thing:4', tableName: 'thing', createdAt: 0, v: 2 },
    ]);
    // Chained: each statement runs only if the one before it committed.
    const skip = `IF !$ok0 { THROW "${rows.BATCH_SKIPPED}" }; `;
    // An UPDATE also reads the ledger version on either side of it (where the
    // ledger row exists) and whether the row is there, and the last statement
    // answers every row's block value.
    const update = (i: number) =>
      `LET $vk = type::record('_00_version', [$id${i}]); LET $vb = IF record::exists($vk) { $vk.version }; UPDATE $id${i} MERGE $data${i} RETURN NONE; { ok: true, vb: $vb, va: IF record::exists($vk) { $vk.version }, ex: record::exists($id${i}) }`;
    expect(sql.split(';\n')).toEqual([
      'LET $ok0 = { CREATE ONLY $id0 SET a = $d0_a; true }',
      `LET $ok1 = { ${skip}${update(1)} }`,
      `LET $ok2 = { ${skip.replace('$ok0', '$ok1')}DELETE $id2; true }`,
      `LET $ok3 = { ${skip.replace('$ok0', '$ok2')}${update(3)} }`,
      'RETURN [$ok0, $ok1, $ok2, $ok3]',
    ]);
    expect(sql).toBe(
      [
        'LET $ok0 = { CREATE ONLY $id0 SET a = $d0_a; true }',
        `LET $ok1 = { IF !$ok0 { THROW "${rows.BATCH_SKIPPED}" }; LET $vk = type::record('_00_version', [$id1]); LET $vb = IF record::exists($vk) { $vk.version }; UPDATE $id1 MERGE $data1 RETURN NONE; { ok: true, vb: $vb, va: IF record::exists($vk) { $vk.version }, ex: record::exists($id1) } }`,
        `LET $ok2 = { IF !$ok1 { THROW "${rows.BATCH_SKIPPED}" }; DELETE $id2; true }`,
        `LET $ok3 = { IF !$ok2 { THROW "${rows.BATCH_SKIPPED}" }; LET $vk = type::record('_00_version', [$id3]); LET $vb = IF record::exists($vk) { $vk.version }; UPDATE $id3 MERGE $data3 RETURN NONE; { ok: true, vb: $vb, va: IF record::exists($vk) { $vk.version }, ex: record::exists($id3) } }`,
        'RETURN [$ok0, $ok1, $ok2, $ok3]',
      ].join(';\n')
    );
    expect(vars).toEqual({
      id0: rid('thing', '1'),
      d0_a: 1,
      id1: rid('thing', '2'),
      data1: { b: 2 },
      id2: rid('thing', '3'),
      id3: rid('thing', '4'),
      data3: {},
    });
    expect(rows.remoteBatch([{ id: 'm', mutationType: 'create', recordId: 'thing:9', tableName: 'thing', createdAt: 0, v: 2 }]).sql).toBe(
      'LET $ok0 = { CREATE ONLY $id0 SET ; true };\nRETURN [$ok0]'
    );
  });

  it('with acks every row records itself, and an in-doubt row is skipped once committed', () => {
    const id = (n: string, client: string) => `_00_pending_mutations:1700000000000_000${n}_${client}`;
    const [a, x, b, c, legacy] = [id('1', 'ca'), id('2', 'cb'), id('3', 'ca'), id('4', 'ca'), '_00_pending_mutations:m9'];
    const row = (rid: string, mutationType: rows.PendingMutationRow['mutationType'], recordId: string, data?: Record<string, unknown>): rows.PendingMutationRow => ({
      id: rid,
      mutationType,
      recordId,
      tableName: 'thing',
      data,
      createdAt: 0,
      v: 2,
    });
    const { sql, vars } = rows.remoteBatch(
      [row(a, 'update', 'thing:1', { x: 1 }), row(x, 'delete', 'thing:9'), row(b, 'delete', 'thing:2'), row(c, 'create', 'thing:3', { x: 1 }), row(legacy, 'delete', 'thing:4')],
      new Set([a, x, b]),
      true
    );
    const stmts = sql.split(';\n');
    const guard = (prev: number) => `IF !$ok${prev} { THROW "${rows.BATCH_SKIPPED}" }; `;
    const ack = (i: number) =>
      `IF array::len((UPSERT type::record('_00_client', [$auth.id, $c${i}]) SET last = $m${i}, at = time::now() RETURN VALUE id)) = 0 { THROW "sp00ky: the server refused the _00_client ack" }`;
    const last = (i: number) => `LET $last = type::record('_00_client', [$auth.id, $c${i}]).last; IF $last != NONE AND $a${i} CONTAINS $last`;
    // In doubt: skipped when the last id applied for its client is it or one
    // of that client's later in-doubt rows; a skipped UPDATE answers no versions.
    expect(stmts[0]).toBe(
      `LET $ok0 = { ${last(0)} { { ok: true, applied: true } } ELSE { LET $vk = type::record('_00_version', [$id0]); LET $vb = IF record::exists($vk) { $vk.version }; UPDATE $id0 MERGE $data0 RETURN NONE; ${ack(0)}; { ok: true, vb: $vb, va: IF record::exists($vk) { $vk.version }, ex: record::exists($id0) } } }`
    );
    expect(stmts[1]).toBe(`LET $ok1 = { ${guard(0)}${last(1)} { true } ELSE { DELETE $id1; ${ack(1)}; true } }`);
    expect(stmts[2]).toBe(`LET $ok2 = { ${guard(1)}${last(2)} { true } ELSE { DELETE $id2; ${ack(2)}; true } }`);
    // Not in doubt: it records itself and runs.
    expect(stmts[3]).toBe(`LET $ok3 = { ${guard(2)}CREATE ONLY $id3 SET x = $d3_x; ${ack(3)}; true }`);
    // A legacy id names no client: no ack.
    expect(stmts[4]).toBe(`LET $ok4 = { ${guard(3)}DELETE $id4; true }`);
    expect(stmts[5]).toBe('RETURN [$ok0, $ok1, $ok2, $ok3, $ok4]');
    // Each in-doubt row carries its own client's in-doubt ids from itself on, in batch order.
    expect(vars.a0).toEqual([a, b]);
    expect(vars.a1).toEqual([x]);
    expect(vars.a2).toEqual([b]);
    expect(vars).not.toHaveProperty('a3');
    expect([vars.c0, vars.c1, vars.c2, vars.c3]).toEqual(['ca', 'cb', 'ca', 'ca']);
    expect([vars.m0, vars.m3]).toEqual([a, c]);
    expect(vars).not.toHaveProperty('m4');
    // Without acks (anonymous, or a server without `_00_client`): as before.
    expect(rows.remoteBatch([row(a, 'delete', 'thing:1')], new Set([a])).sql).toBe('LET $ok0 = { DELETE $id0; true };\nRETURN [$ok0]');
    expect(rows.isClientAckError("The table '_00_client' does not exist")).toBe(true);
    // A dropped ack (a table auto-created with PERMISSIONS NONE) throws this.
    expect(rows.ACK_REFUSED).toBe('sp00ky: the server refused the _00_client ack');
    expect(rows.isClientAckError(`An error occurred: ${rows.ACK_REFUSED}`)).toBe(true);
    expect(rows.isClientAckError('Database record `thing:1` already exists')).toBe(false);
  });

  it('an UPDATE of a long text that changed in one stretch carries the stretch and checks what it goes into', () => {
    const text = 'some "scene" '.repeat(2000);
    const edited = `${text.slice(0, 5000)}XY${text.slice(5000)}`;
    const row = (id: string, data: Record<string, unknown>, beforeRecord: Record<string, unknown> | null): rows.PendingMutationRow => ({
      id,
      mutationType: 'update',
      recordId: 'thing:1',
      tableName: 'thing',
      data,
      beforeRecord,
      createdAt: 0,
      v: 2,
    });
    const edit = row('m1', { text: edited, n: 1 }, { id: 'thing:1', text, n: 0 });
    const { sql, vars } = rows.remoteBatch([edit]);
    expect(vars.data0).toEqual({ n: 1 });
    expect(vars.s0_text).toEqual({ head: 5000, tail: 5000, text: 'XY', length: text.length, hash: joaat(text) });
    expect(JSON.stringify(vars).length).toBeLessThan(400);
    const throws = `THROW "${SPLICE_BASE}"`;
    expect(sql).toContain(
      `LET $was_text = $id0.text; IF $was_text = NONE OR $was_text = NULL { ${throws} }; ` +
        `IF string::len($was_text) != $s0_text.length OR crypto::joaat($was_text) != $s0_text.hash { ${throws} }; ` +
        `UPDATE $id0 MERGE { text: string::concat(string::slice($was_text, 0, $s0_text.head), $s0_text.text, string::slice($was_text, $s0_text.tail)), n: $data0.n } RETURN NONE`
    );
    // Refused before, no text to compare with, or too much of it new: whole.
    for (const batch of [
      rows.remoteBatch([edit], new Set(), false, new Set(['m1'])),
      rows.remoteBatch([row('m2', { text: edited, n: 1 }, null)]),
      rows.remoteBatch([row('m3', { text: edited, n: 1 }, { id: 'thing:1', text: 'z'.repeat(9000), n: 0 })]),
    ]) {
      expect(batch.sql).toContain('UPDATE $id0 MERGE $data0 RETURN NONE');
      expect(batch.vars.data0).toEqual({ text: edited, n: 1 });
    }
  });

  it('updateProbes read the last statement per row', () => {
    const ok = (result: unknown = null) => ({ status: 'OK' as const, result });
    const results = [ok(), ok(), ok(), ok([true, { ok: true, vb: 1, va: 2, ex: true }, { ok: true }])];
    expect(rows.updateProbes(results, 3)).toEqual([null, { before: 1, after: 2, exists: true }, { before: null, after: null, exists: null }]);
    // Fewer items than rows (a row that did not run reads as NONE): no probe.
    expect(rows.updateProbes([ok(), ok(), ok([{ ok: true, vb: 3, va: 4 }])], 2)).toEqual([{ before: 3, after: 4, exists: null }, null]);
    // A row another client deleted: gone, and no versions read.
    expect(rows.updateProbes([ok(), ok([{ ok: true, ex: false }])], 1)).toEqual([{ before: null, after: null, exists: false }]);
    // Non-numeric versions and a non-boolean `ex` are unknown.
    expect(rows.updateProbes([ok(), ok([{ ok: true, vb: 'x', va: Number.NaN, ex: 'false' }])], 1)).toEqual([{ before: null, after: null, exists: null }]);
    // No last statement (a cut answer), an error in it, or not an array: nothing known.
    expect(rows.updateProbes(results.slice(0, 3), 3)).toEqual([null, null, null]);
    expect(rows.updateProbes([...results.slice(0, 3), { status: 'ERR' as const, error: 'boom' }], 3)).toEqual([null, null, null]);
    expect(rows.updateProbes([...results.slice(0, 3), ok({ vb: 1 })], 3)).toEqual([null, null, null]);
  });

  it('an in-doubt CREATE is a no-op when the server row matches every field no later in-doubt row of it may have changed', () => {
    const row = (id: string, mutationType: rows.PendingMutationRow['mutationType'], recordId: string, data?: Record<string, unknown>): rows.PendingMutationRow => ({
      id,
      mutationType,
      recordId,
      tableName: recordId.split(':')[0],
      data,
      createdAt: 0,
      v: 2,
    });
    const was = (i: number, ...keys: string[]) =>
      `LET $was${i} = (SELECT * FROM ONLY $id${i}); IF ${[`($was${i} = NONE)`, ...keys.map((k) => `($was${i}.${k} != $d${i}_${k})`)].join(' OR ')} { CREATE ONLY $id${i} SET ${['a', 'b']
        .map((k) => `${k} = $d${i}_${k}`)
        .join(', ')} }`;
    const statement = (sql: string, i: number) => sql.split(';\n')[i].replace(/^LET \$ok\d+ = \{ (IF !\$ok\d+ \{ THROW "[^"]+" \}; )?/, '').replace(/; true \}$/, '');
    const batch = [
      row('m1', 'create', 'thing:1', { a: 1, b: 1 }),
      row('m2', 'update', 'thing:1', { b: 2 }),
      row('m3', 'create', 'thing:2', { a: 1, b: 1 }),
      row('m4', 'update', 'thing:2', { a: 2 }), // not in doubt: it never ran
      row('m5', 'create', 'thing:3', { a: 1, b: 1 }),
      row('m6', 'delete', 'thing:3'),
      row('m7', 'create', 'thing:4', { a: 1, b: 1 }),
      row('m8', 'update', 'thing:9', { a: 2 }), // another record
      row('m9', 'update', 'thing:1'), // no payload: changes nothing
    ];
    const { sql } = rows.remoteBatch(batch, new Set(['m1', 'm2', 'm3', 'm5', 'm6', 'm8', 'm9']));
    expect(statement(sql, 0)).toBe(was(0, 'a')); // b may be m2's
    expect(statement(sql, 2)).toBe(was(2, 'a', 'b'));
    expect(statement(sql, 4)).toBe(was(4)); // m6 may have deleted it and something else re-created it
    expect(statement(sql, 6)).toBe('CREATE ONLY $id6 SET a = $d6_a, b = $d6_b'); // not in doubt: strict
    // A CRDT log row's id is fresh and the row immutable: existence is proof, in doubt or not.
    expect(statement(rows.remoteBatch([row('l', 'create', 'doc__crdt_log:1', { a: 1, b: 1 })]).sql, 0)).toBe(was(0));
    expect(statement(rows.remoteBatch([row('e', 'create', 'thing:5')], new Set(['e'])).sql, 0)).toBe(
      'LET $was0 = (SELECT * FROM ONLY $id0); IF ($was0 = NONE) { CREATE ONLY $id0 SET  }'
    );
  });
});

describe('rollback plans', () => {
  const pending = (type: rows.PendingMutationRow['mutationType']): rows.PendingMutationRow => ({
    id: '_00_pending_mutations:m',
    mutationType: type,
    recordId: 'thing:1',
    tableName: 'thing',
    data: { a: 1 },
    createdAt: 1,
    v: 2,
  });
  it('create reverts by delete', () => {
    const plan = rows.planRevert(pending('create'), null);
    expect(plan.revert).toBe('full');
    expect(plan.tx!.query.sql).toBe('BEGIN TRANSACTION;\nDELETE $id;\nCOMMIT TRANSACTION;');
    expect(plan.circuit).toEqual({ table: 'thing', op: 'DELETE', id: 'thing:1', record: { a: 1 } });
    expect(rows.planRevert({ ...pending('create'), data: undefined }, null).circuit.record).toEqual({});
  });
  it('update / delete restore beforeRecord, or are partial without it', () => {
    const before = { id: 'thing:1', a: 0, _00_rv: 3 };
    const upd = rows.planRevert(pending('update'), before);
    expect(upd.tx!.query.sql).toBe('BEGIN TRANSACTION;\nUPSERT ONLY $id REPLACE $content;\nCOMMIT TRANSACTION;');
    expect(upd.tx!.vars).toEqual({ id: rid('thing', '1'), content: { a: 0, _00_rv: 3 } });
    expect(upd.circuit).toMatchObject({ op: 'UPDATE', record: { a: 0, _00_rv: 3, id: rid('thing', '1') } });
    const del = rows.planRevert(pending('delete'), before);
    expect(del.circuit.op).toBe('CREATE');
    const partial = rows.planRevert(pending('update'), null);
    expect(partial).toEqual({ tx: null, circuit: { table: 'thing', op: 'UPDATE', id: 'thing:1', record: {} }, revert: 'partial' });
  });
  it('failed rows: build, move tx, delete statements, parse', () => {
    const failed = rows.buildFailedRow(pending('update'), { message: 'denied', kind: 'application' }, { id: 'thing:1' }, 2, 99, 'full');
    expect(failed).toMatchObject({ id: '_00_pending_mutations:m', attempts: 2, failedAt: 99, revert: 'full', beforeRecord: { id: 'thing:1' } });
    const { query, vars } = rows.moveToFailedTx(failed);
    expect(query.sql).toBe('BEGIN TRANSACTION;\nCREATE ONLY $fid CONTENT $failed;DELETE $mid;\nCOMMIT TRANSACTION;');
    expect(vars.fid).toEqual(rid('_00_failed_mutations', 'm'));
    expect(vars.mid).toEqual(rid('_00_pending_mutations', 'm'));
    expect((vars.failed as Record<string, unknown>).id).toBeUndefined();
    expect(rows.deletePendingRow('_00_pending_mutations:m')).toEqual({ sql: 'DELETE $mid', vars: { mid: rid('_00_pending_mutations', 'm') } });
    expect(rows.deleteFailedRow('_00_pending_mutations:m')).toEqual({ sql: 'DELETE $fid', vars: { fid: rid('_00_failed_mutations', 'm') } });
    const parsed = rows.parseFailedRow({ ...failed, id: '_00_failed_mutations:⟨m⟩' });
    expect(parsed).toMatchObject({ id: '_00_pending_mutations:m', mutationType: 'update', error: { message: 'denied', kind: 'application' }, revert: 'full' });
    expect(rows.parseFailedRow({ id: '_00_failed_mutations:m', mutationType: 'delete', recordId: 'thing:2', error: { kind: 'unreplayable' }, revert: 'partial' })).toMatchObject({
      tableName: 'thing',
      error: { message: 'unknown', kind: 'unreplayable' },
      attempts: 0,
      createdAt: 0,
      failedAt: 0,
      revert: 'partial',
      beforeRecord: null,
      data: undefined,
    });
    expect(rows.parseFailedRow(null)).toBeNull();
    expect(rows.parseFailedRow({ id: '_00_failed_mutations:m', mutationType: 'create', recordId: 'thing:1' })!.error).toEqual({ message: 'unknown', kind: 'application' });
    expect(rows.parseFailedRow({ mutationType: 'nope', recordId: 'x' })).toBeNull();
    expect(rows.parseFailedRow({ mutationType: 'delete', recordId: 1 })).toBeNull();
  });
});

describe('hydrateRowData', () => {
  const columns = { owner: { recordId: true }, at: { dateTime: true }, n: {} } as any;
  const base: rows.PendingMutationRow = { id: 'm', mutationType: 'create', recordId: 'thing:1', tableName: 'thing', createdAt: 0, v: 2 };
  it('re-types record and datetime fields from the schema, keeps unknown keys, leaves rows without data or schema alone', () => {
    const out = rows.hydrateRowData({ ...base, data: { owner: 'user:u1', at: '2026-01-02T00:00:00.000Z', n: 1, extra: 'x' } }, columns);
    expect(out.data).toEqual({ owner: rid('user', 'u1'), at: new Date('2026-01-02T00:00:00.000Z'), n: 1, extra: 'x' });
    expect(rows.hydrateRowData(base, columns)).toBe(base);
    const noSchema = { ...base, data: { owner: 'user:u1' } };
    expect(rows.hydrateRowData(noSchema, null)).toBe(noSchema);
  });
  it('sends a payload the schema rejects as it is', () => {
    const bad = { ...base, data: { owner: 42 } };
    expect(rows.hydrateRowData(bad, columns)).toBe(bad);
  });
});
