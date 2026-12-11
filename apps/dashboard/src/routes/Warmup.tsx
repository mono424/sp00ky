import { For, Show, createMemo, createResource, createSignal, onCleanup } from 'solid-js';
import { api } from '../api/client';
import type { HeldIndexRow, IndexDemandRow, IndexesPayload, SspIndexes, Warmth } from '../api/types';
import { PageHead } from '../components/Chrome';
import { FxCell, Sq } from '../components/Frame';
import { formatBytes, formatCount, formatDuration } from '../lib/format';

/**
 * Warm-up: which secondary indexes each SSP keeps built, and when.
 *
 * Every registration counts the indexes it reads per hour of the week; the
 * SSP keeps an index warm all week when it is busy enough over the week, and
 * otherwise in each hour that is (see `ssp_protocol::index_demand`). This
 * page reads the record each SSP keeps (`GET /admin/api/indexes`): what it
 * holds and pins now, and the week of demand behind it, one grid per index.
 *
 * Hours arrive Monday 00:00 UTC first and are turned to the viewer's local
 * time, whole hours only.
 */

const POLL_MS = 60_000;
const WEEK = 168;
const DAYS = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'];
const HOURS = Array.from({ length: 24 }, (_, h) => h);

const OFFSET = Math.round(-new Date().getTimezoneOffset() / 60);
const ZONE = OFFSET === 0 ? 'UTC' : `UTC${OFFSET > 0 ? '+' : '−'}${Math.abs(OFFSET)}`;
const toLocal = (utcHour: number) => (((utcHour + OFFSET) % WEEK) + WEEK) % WEEK;
/** A week of hours, Monday 00:00 local first. */
function local<T>(utc: T[]): T[] {
  const out = new Array<T>(WEEK);
  utc.forEach((v, h) => {
    out[toLocal(h)] = v;
  });
  return out;
}
const hourLabel = (i: number) => `${DAYS[Math.floor(i / 24)]} ${String(i % 24).padStart(2, '0')}:00`;

/** An index as the page lists it: what demand says about it, and whether the SSP holds it. */
interface Row {
  key: string;
  table: string;
  name: string;
  held?: HeldIndexRow;
  demand?: IndexDemandRow;
}

/** Demand's order first (wanted now, then busiest), then what is held with no demand yet. */
function rowsOf(ssp: SspIndexes): Row[] {
  const rows = new Map<string, Row>();
  for (const d of ssp.demand?.indexes ?? []) {
    const key = `${d.table}.${d.name}`;
    rows.set(key, { key, table: d.table, name: d.name, demand: d });
  }
  for (const h of ssp.indexes) {
    const key = `${h.table}.${h.name}`;
    const row = rows.get(key);
    if (row) row.held = h;
    else rows.set(key, { key, table: h.table, name: h.name, held: h });
  }
  return [...rows.values()];
}

const warmthText = (w: Warmth | null | undefined, demand: boolean) =>
  !demand ? 'no demand yet' : !w ? 'on first use' : w.kind === 'always' ? 'always' : `${w.hours} h / week`;

function stateOf(r: Row): { tone: string; text: string } {
  if (r.held?.pinned) return { tone: 'pin', text: 'pinned' };
  if (r.held) return { tone: '', text: r.held.idle_ms === 0 ? 'in use' : `idle ${formatDuration(r.held.idle_ms)}` };
  if (r.demand?.warm_now) return { tone: 'warn', text: 'wanted, not built' };
  return { tone: 'idle', text: 'not held' };
}

/** Its busiest hour of the week: what makes an index warm, all week or in that hour. */
const peak = (d: IndexDemandRow | undefined) => (d ? Math.max(0, ...d.rates.map((r) => r ?? 0)) : null);

const rate = (v: number | null | undefined) => (v == null ? '—' : v < 10 ? v.toFixed(1) : Math.round(v).toString());
const served = (hours: number) => (hours < 48 ? { v: hours.toFixed(1), u: 'h' } : { v: (hours / 24).toFixed(1), u: 'days' });

/** 0..1 on a log scale from nothing to the busiest hour, the warm rate a third of the way. */
function scale(rates: (number | null)[], warmRate: number) {
  const hi = Math.max(warmRate * 4, ...rates.map((r) => r ?? 0));
  return (r: number | null) => (r == null || r <= 0 ? 0 : Math.log1p(r / warmRate) / Math.log1p(hi / warmRate));
}

export function Warmup() {
  const [result, { refetch }] = createResource(() => api.getResult<IndexesPayload>('/indexes'));
  const timer = setInterval(() => !document.hidden && void refetch(), POLL_MS);
  onCleanup(() => clearInterval(timer));

  const data = () => {
    const r = result();
    return r?.ok ? r.value : undefined;
  };
  const error = () => {
    const r = result();
    return r && !r.ok ? r.message : undefined;
  };

  const [sspId, setSspId] = createSignal<string>();
  // Every deploy starts a new SSP and its record outlives it, so the serving
  // ones are tabs and the retired ones wait in a select.
  const serving = () => data()?.ssps.filter((s) => s.live) ?? [];
  const retired = () => data()?.ssps.filter((s) => !s.live) ?? [];
  const ssp = createMemo(() => {
    const all = data()?.ssps ?? [];
    return all.find((s) => s.ssp_id === sspId()) ?? all.find((s) => s.live) ?? all[0];
  });
  const rows = createMemo(() => (ssp() ? rowsOf(ssp()!) : []));
  const [picked, setPicked] = createSignal<string>();
  const selected = createMemo(() => {
    const all = rows();
    return all.find((r) => r.key === picked() && r.demand) ?? all.find((r) => r.demand);
  });

  const pinned = () => ssp()?.indexes.filter((h) => h.pinned) ?? [];
  const count = (kind: Warmth['kind']) => ssp()?.demand?.indexes.filter((d) => d.warmth?.kind === kind).length ?? 0;
  const observedHours = () => ssp()?.demand?.observed_hours ?? 0;

  return (
    <>
      <PageHead
        title="Warm-up"
        subtitle={<span class="cap">indexes kept built ahead of demand</span>}
        actions={
          <Show when={(data()?.ssps.length ?? 0) > 1}>
            <div class="wu-pick">
              <Show when={serving().length > 0}>
                <div class="fx-range" role="tablist" aria-label="Serving SSPs">
                  <For each={serving()}>
                    {(s) => (
                      <button
                        role="tab"
                        aria-selected={s.ssp_id === ssp()?.ssp_id}
                        classList={{ on: s.ssp_id === ssp()?.ssp_id }}
                        title="serving"
                        onClick={() => setSspId(s.ssp_id)}
                      >
                        {s.ssp_id}
                      </button>
                    )}
                  </For>
                </div>
              </Show>
              <Show when={retired().length > 0}>
                <label class="wu-past" classList={{ on: !!ssp() && !ssp()!.live }}>
                  <select
                    aria-label="Retired SSPs"
                    value={ssp()?.live ? '' : (ssp()?.ssp_id ?? '')}
                    onChange={(e) => setSspId(e.currentTarget.value || serving()[0]?.ssp_id)}
                  >
                    <option value="">Retired · {retired().length}</option>
                    <For each={retired()}>
                      {(s) => (
                        <option value={s.ssp_id}>
                          {s.ssp_id} · gone {formatDuration(s.age_ms)}
                        </option>
                      )}
                    </For>
                  </select>
                  <svg width="12" height="12" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true">
                    <path d="M7 10l5 5 5-5" />
                  </svg>
                </label>
              </Show>
            </div>
          </Show>
        }
      />

      <Show when={error()}>
        {(message) => (
          <section class="fx-row">
            <FxCell>
              <div class="fx-log bad"><span class="fx-what">{message()}</span></div>
            </FxCell>
          </section>
        )}
      </Show>

      <Show when={data()}>
        {(d) => (
          <Show
            when={ssp()}
            fallback={
              <section class="fx-row">
                <FxCell>
                  <div class="fx-empty">
                    No SSP has recorded its indexes yet. A serving SSP writes its record within a minute of
                    going Ready, from sp00ky 1.0.0-beta.16.
                  </div>
                </FxCell>
              </section>
            }
          >
            {(s) => (
              <div class="fx-page">
                {/* what is warm, and how much the SSP has learned ===================== */}
                <section class="fx-row" style={{ 'grid-template-columns': 'repeat(4, minmax(0, 1fr))' }}>
                  <FxCell label="Pinned now" meta={<span>{s().live ? 'serving' : `gone ${formatDuration(s().age_ms)}`}</span>}>
                    <div class="fx-big">
                      {pinned().length}
                      <small>{formatBytes(pinned().reduce((a, h) => a + h.bytes, 0))}</small>
                    </div>
                    <div class="fx-sub cap">
                      <span>
                        of <b>{s().indexes.length}</b> held
                      </span>
                    </div>
                  </FxCell>
                  <FxCell label="Always warm">
                    <div class="fx-big">{count('always')}</div>
                    <div class="fx-sub cap">
                      <span>
                        busy all week, ≥ <b>{d().warm_rate}</b> / h
                      </span>
                    </div>
                  </FxCell>
                  <FxCell label="Periodic">
                    <div class="fx-big">{count('periodic')}</div>
                    <div class="fx-sub cap">
                      <span>
                        warm in their busy hours, from <b>{Math.round(d().lead_ms / 60_000)} min</b> before
                      </span>
                    </div>
                  </FxCell>
                  <FxCell label="Learned from">
                    <div class="fx-big">
                      {served(observedHours()).v}
                      <small>{served(observedHours()).u} served</small>
                    </div>
                    <div class="fx-sub cap">
                      <Show
                        when={observedHours() >= 24}
                        fallback={<span class="warn">learning: always-warm needs a day served</span>}
                      >
                        <span>
                          counts halve every <b>{Math.round(d().half_life_ms / 86_400_000)} days</b>
                        </span>
                      </Show>
                    </div>
                  </FxCell>
                </section>

                {/* one index's week ================================================= */}
                <Show
                  when={selected()}
                  fallback={
                    <section class="fx-row">
                      <FxCell label="Demand by hour">
                        <div class="fx-empty">
                          No registration has been counted yet. Each one that reads an index adds to its hour of
                          the week.
                        </div>
                      </FxCell>
                    </section>
                  }
                >
                  {(row) => (
                    <section class="fx-row" style={{ 'grid-template-columns': 'minmax(0, 2.6fr) minmax(0, 1fr)' }}>
                      <FxCell
                        label={<span class="wu-name">{row().key}</span>}
                        meta={<span>registrations per served hour · {ZONE}</span>}
                      >
                        <WeekGrid
                          demand={row().demand!}
                          observed={s().demand!.observed}
                          nowHour={d().hour_of_week}
                          warmRate={d().warm_rate}
                        />
                        <div class="wu-legend cap">
                          <span class="wu-key">
                            <i class="wu-c" style={{ '--t': 0.25 }} />
                            <i class="wu-c" style={{ '--t': 0.6 }} />
                            <i class="wu-c" style={{ '--t': 1 }} />
                            fewer to more
                          </span>
                          <span class="wu-key">
                            <i class="wu-c warm" style={{ '--t': 0.7 }} />
                            warm
                          </span>
                          <span class="wu-key">
                            <i class="wu-c none" />
                            not served yet
                          </span>
                          <span class="wu-key">
                            <i class="wu-c now" />
                            now
                          </span>
                        </div>
                      </FxCell>
                      <FxCell label="Index">
                        <dl class="wu-facts">
                          <dt class="cap">Warm</dt>
                          <dd>{warmthText(row().demand?.warmth, true)}</dd>
                          <dt class="cap">Now</dt>
                          <dd class="wu-state">
                            <Sq tone={stateOf(row()).tone} />
                            {stateOf(row()).text}
                          </dd>
                          <dt class="cap">Rate</dt>
                          <dd>
                            {rate(peak(row().demand))} / h at peak · {rate(row().demand?.week_rate)} / h over the week
                          </dd>
                          <dt class="cap">Counted</dt>
                          <dd>{formatCount(Math.round(row().demand?.registrations ?? 0))} registrations</dd>
                          <Show when={row().held}>
                            {(h) => (
                              <>
                                <dt class="cap">Size</dt>
                                <dd>
                                  {formatBytes(h().bytes)} · {formatCount(h().rows)} rows
                                </dd>
                                <dt class="cap">Fields</dt>
                                <dd class="wu-fields" title={h().fields.join(', ')}>
                                  {h().fields.join(', ')}
                                </dd>
                              </>
                            )}
                          </Show>
                        </dl>
                      </FxCell>
                    </section>
                  )}
                </Show>

                {/* every index ======================================================= */}
                <section class="fx-row">
                  <FxCell label="Indexes" meta={<span><b>{rows().length}</b></span>}>
                    <table class="fx-list wu-list">
                      <colgroup>
                        <col />
                        <col class="wu-c-warm" />
                        <col class="wu-c-week" />
                        <col class="wu-c-rate" />
                        <col class="wu-c-state" />
                        <col class="wu-c-size" />
                      </colgroup>
                      <thead>
                        <tr>
                          <th class="cap">Index</th>
                          <th class="cap">Warm</th>
                          <th class="cap wu-week-h">Week · {ZONE}</th>
                          <th class="cap r" title="Registrations per served hour in its busiest hour of the week">Peak / h</th>
                          <th class="cap">Now</th>
                          <th class="cap r">Size</th>
                        </tr>
                      </thead>
                      <tbody>
                        <For each={rows()}>
                          {(r) => (
                            <tr
                              classList={{ on: r.key === selected()?.key, pick: !!r.demand }}
                              onClick={() => r.demand && setPicked(r.key)}
                            >
                              <td>
                                <span class="fx-who">
                                  <Sq tone={stateOf(r).tone} />
                                  <span class="wu-name" title={r.key}>
                                    <span class="wu-table">{r.table}.</span>
                                    {r.name}
                                  </span>
                                </span>
                              </td>
                              <td>{warmthText(r.demand?.warmth, !!r.demand)}</td>
                              <td class="wu-week-c">
                                <Show when={r.demand}>
                                  {(dm) => <WeekStrip demand={dm()} nowHour={d().hour_of_week} warmRate={d().warm_rate} />}
                                </Show>
                              </td>
                              <td class="r">{rate(peak(r.demand))}</td>
                              <td classList={{ warn: stateOf(r).tone === 'warn' }}>{stateOf(r).text}</td>
                              <td class="r">{r.held ? formatBytes(r.held.bytes) : '—'}</td>
                            </tr>
                          )}
                        </For>
                      </tbody>
                    </table>
                  </FxCell>
                </section>
              </div>
            )}
          </Show>
        )}
      </Show>
    </>
  );
}

/** One index's week as a grid: a row per day, a column per hour. */
function WeekGrid(props: { demand: IndexDemandRow; observed: number[]; nowHour: number; warmRate: number }) {
  const rates = createMemo(() => local(props.demand.rates));
  const warm = createMemo(() => local(props.demand.warm_hours));
  const level = createMemo(() => scale(props.demand.rates, props.warmRate));
  const now = () => toLocal(props.nowHour);
  return (
    <div class="wu-grid" role="img" aria-label={`Registrations per served hour of ${props.demand.table}.${props.demand.name}, by hour of the week`}>
      <span />
      <For each={HOURS}>{(h) => <span class="wu-hour cap">{h % 3 === 0 ? String(h).padStart(2, '0') : ''}</span>}</For>
      <For each={DAYS}>
        {(day, d) => (
          <>
            <span class="wu-day cap">{day}</span>
            <For each={HOURS}>
              {(h) => {
                const i = d() * 24 + h;
                const r = () => rates()[i] ?? null;
                return (
                  <i
                    class="wu-c"
                    classList={{ none: r() == null, warm: warm()[i], now: i === now() }}
                    style={{ '--t': level()(r()) }}
                    title={`${hourLabel(i)} · ${r() == null ? 'not served yet' : `${rate(r())} / h${warm()[i] ? ' · warm' : ''}`}`}
                  />
                );
              }}
            </For>
          </>
        )}
      </For>
    </div>
  );
}

/** One index's week in a line: a bar an hour, a gap between days, warm hours in the accent. */
function WeekStrip(props: { demand: IndexDemandRow; nowHour: number; warmRate: number }) {
  const BAR = 3;
  const GAP = 4;
  const H = 14;
  const x = (i: number) => i * BAR + Math.floor(i / 24) * GAP;
  const width = x(WEEK - 1) + BAR;
  const bars = createMemo(() => {
    const rates = local(props.demand.rates);
    const warm = local(props.demand.warm_hours);
    const level = scale(props.demand.rates, props.warmRate);
    return rates.map((r, i) => ({ i, r, warm: warm[i]!, h: r == null ? 1 : r <= 0 ? 1 : Math.max(2, level(r) * H) }));
  });
  const now = () => toLocal(props.nowHour);
  return (
    <svg class="wu-strip" viewBox={`0 0 ${width} ${H}`} preserveAspectRatio="none" aria-hidden="true">
      <For each={bars()}>
        {(b) => (
          <rect
            x={x(b.i)}
            y={H - b.h}
            width={BAR - 1}
            height={b.h}
            class={b.r == null ? 'none' : b.warm ? 'warm' : b.r > 0 ? 'some' : 'zero'}
          />
        )}
      </For>
      <rect class="now" x={x(now()) - 0.5} y={0} width={BAR} height={H} />
    </svg>
  );
}
