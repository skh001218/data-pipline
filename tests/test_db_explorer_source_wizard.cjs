const assert = require('node:assert/strict');
const { setTimeout: delay } = require('node:timers/promises');
const { test } = require('node:test');
const { mount, mountOwned } = require('../db_explorer/web/source_wizard.js');

const api = '/api/admin/sources';

class Element {
  constructor(tagName, ownerDocument) {
    this.tagName = tagName;
    this.ownerDocument = ownerDocument;
    this.children = [];
    this.attributes = new Map();
    this.listeners = new Map();
    this.disabled = false;
    this.value = '';
    this.text = '';
  }

  set textContent(value) {
    this.text = String(value);
    this.replaceChildren();
  }

  get textContent() {
    return this.text + this.children.map(child => child.textContent).join('');
  }

  append(child) {
    child.parent = this;
    this.children.push(child);
  }

  replaceChildren() {
    for (const child of this.children) child.parent = null;
    this.children = [];
  }

  remove() {
    this.parent.children = this.parent.children.filter(child => child !== this);
    this.parent = null;
  }

  setAttribute(key, value) { this.attributes.set(key, value); }
  get parentNode() { return this.parent; }
  contains(node) { return this === node || this.children.some(child => child.contains(node)); }
  removeAttribute(key) { this.attributes.delete(key); }
  focus() { this.ownerDocument.activeElement = this; }
  addEventListener(type, listener) { this.listeners.set(type, listener); }

  dispatch(type) {
    let prevented = false;
    this.listeners.get(type)?.({ preventDefault() { prevented = true; } });
    return prevented;
  }

  querySelectorAll(selector) {
    const selectors = selector.split(', ');
    const matches = this.children.filter(child => selectors.some(part => part.startsWith('[')
      ? child.attributes.has(part.slice(1, -1))
      : child.tagName === part));
    return matches.concat(this.children.flatMap(child => child.querySelectorAll(selector)));
  }
}

function createView() {
  const document = { createElement: tag => new Element(tag, document) };
  return document.createElement('main');
}

function control(view, label) {
  const wrapper = view.querySelectorAll('label').find(node => node.text === label);
  assert.ok(wrapper, 'Missing field ' + label);
  return wrapper.children[0];
}

function input(view, label, value) {
  const element = control(view, label);
  element.value = value;
  element.dispatch(element.tagName === 'select' ? 'change' : 'input');
  return element;
}

function findButton(view, label) {
  const button = view.querySelectorAll('button').find(node => node.text === label);
  assert.ok(button, 'Missing button ' + label);
  return button;
}

function click(view, label) {
  const button = findButton(view, label);
  assert.equal(button.disabled, false, label + ' is disabled');
  if (button.type === 'submit') {
    let form = button.parent;
    while (form && form.tagName !== 'form') form = form.parent;
    assert.ok(form, label + ' is outside a form');
    assert.equal(form.dispatch('submit'), true, label + ' did not prevent native submission');
  } else {
    button.dispatch('click');
  }
}

async function until(condition) {
  for (let attempt = 0; attempt < 500; attempt++) {
    if (condition()) return;
    await delay(2);
  }
  assert.fail('Wizard did not reach the expected state');
}

function writeConnection(view) {
  input(view, '연결 이름', 'Warehouse');
  input(view, '호스트', 'warehouse.test');
  input(view, '포트', '5432');
  input(view, '데이터베이스', 'warehouse');
  input(view, '사용자 이름', 'fixture-user');
  return input(view, '비밀번호', 'fixture-password');
}

function fixtures(t, view, entries) {
  const calls = [];
  const errors = [];
  const wizard = mount(view, {
    administrator: true,
    pollIntervalMs: 25,
    async request(path, init) {
      const expected = entries[calls.length];
      calls.push({ path, signal: init.signal });
      try {
        assert.ok(expected, 'Unexpected request ' + path);
        const [suffix, method, response, check, status = 200] = expected;
        assert.equal(path, api + suffix);
        assert.equal(init.method, method);
        assert.equal(init.signal.aborted, false);
        if (method === 'POST') assert.equal(init.headers['Content-Type'], 'application/json');
        else assert.equal(init.body, undefined);
        const payload = init.body === undefined ? undefined : JSON.parse(init.body);
        if (suffix !== '/probe') {
          assert.doesNotMatch(init.body || '', /fixture-password|fixture-user|"password"|"username"/);
        }
        if (check) check(payload, init);
        if (status === 'offline') throw new TypeError('Fake connection lost');
        return {
          ok: status >= 200 && status < 300,
          status,
          async json() {
            if (suffix === '/probe') assert.ok(status < 400, 'Probe error bodies must never be read');
            return response;
          },
        };
      } catch (error) {
        if (statusIsOffline(expected, error)) throw error;
        errors.push(error);
        throw error;
      }
    },
  });
  t.after(() => {
    wizard.destroy();
    assert.equal(view.children.length, 0);
    assert.ok(calls.every(call => call.signal.aborted));
    if (errors.length) throw errors[0];
    assert.equal(calls.length, entries.length);
  });
  return wizard;
}

function statusIsOffline(expected, error) {
  return expected?.[4] === 'offline' && error instanceof TypeError && error.message === 'Fake connection lost';
}

const order = { id: 'orders', schema: 'public', name: 'orders' };
const refund = { id: 'refunds', schema: 'public', name: 'refunds' };
const discovery = { objects: [order, refund] };
const orderColumns = [
  { name: 'order_id', type: 'bigint', nullable: false },
  { name: 'updated_at', type: 'timestamptz', nullable: false },
];
const refundColumns = [{ name: 'order_id', type: 'bigint', nullable: false }];
const inspectedOrder = { id: order.id, columns: orderColumns };
const inspectedRefund = { id: refund.id, columns: refundColumns };
const snapshot = { objectId: 'orders', mode: 'snapshot', keyColumn: null, timeColumn: null };

function chooseTables(view, ...indices) {
  const inputs = view.querySelectorAll('input').filter(node => ['checkbox', 'radio'].includes(node.type));
  for (const index of indices) {
    inputs[index].checked = true;
    inputs[index].dispatch('change');
  }
}

function matchPayload(expected) {
  return actual => assert.deepEqual(actual, expected);
}

async function validate(view) {
  click(view, '설정 검증');
  await until(() => view.textContent.includes('설정 검증을 완료했습니다.'));
}

test('requires explicit administrator access and the shell request wrapper', () => {
  const view = createView();
  let called = false;
  assert.equal(mount(view, { administrator: 'true', request() { called = true; } }), null);
  assert.equal(called, false);
  assert.deepEqual(view.children, []);
  assert.throws(() => mount(view, { administrator: true }), /요청 함수/);
});

test('registers PostgreSQL with per-table collection settings, relations and definitions', async t => {
  const view = createView();
  const config = {
    probeId: 'probe-1',
    name: 'Warehouse',
    tables: [
      { objectId: 'orders', mode: 'incremental', keyColumn: 'order_id', timeColumn: 'updated_at' },
      { objectId: 'refunds', mode: 'cdc', keyColumn: 'order_id', timeColumn: null },
    ],
    relations: [{ fromObjectId: 'refunds', fromColumn: 'order_id', toObjectId: 'orders',
      toColumn: 'order_id', definition: '환불 대상 주문' }],
    terms: [{ objectId: 'orders', column: 'order_id', term: '주문 번호', definition: '주문 식별자' }],
  };
  let saveKey;
  const entries = [
    ['', 'GET', { sources: [] }],
    ['/probe', 'POST', { message: 'fixture-password' }, undefined, 502],
    ['/probe', 'POST', { probeId: 'probe-1', cdcCapability: 'supported', warnings: ['public_temp_inherited'] }, payload => {
      assert.deepEqual(payload, { connection: {
        engine: 'postgres', name: 'Warehouse', host: 'warehouse.test', port: 5432, database: 'warehouse',
        username: 'fixture-user', password: 'fixture-password', tls: 'require',
      } });
      assert.equal(control(view, '사용자 이름').value, '');
      assert.equal(control(view, '비밀번호').value, '');
    }],
    ['/discover', 'POST', null, undefined, 503],
    ['/discover', 'POST', discovery, matchPayload({ probeId: 'probe-1' })],
    ['/inspect', 'POST', { objects: [inspectedOrder, inspectedRefund] },
      matchPayload({ probeId: 'probe-1', objectIds: ['orders', 'refunds'] })],
    ['/validate', 'POST', { code: 'invalid_columns', message: 'Internal fixture error' }, matchPayload(config), 422],
    ['/validate', 'POST', { validationId: 'validate-connect' }, matchPayload(config)],
    ['/connect', 'POST', null, (payload, init) => {
      assert.deepEqual(payload, { ...config, validationId: 'validate-connect' });
      saveKey = init.headers['Idempotency-Key'];
      assert.ok(saveKey);
    }, 'offline'],
    ['/connect', 'POST', { jobId: 'job/1' }, (payload, init) => {
      assert.deepEqual(payload, { ...config, validationId: 'validate-connect' });
      assert.equal(init.headers['Idempotency-Key'], saveKey);
    }],
    ['/job/job%2F1', 'GET', { status: 'running', percent: 42 }],
    ['/job/job%2F1', 'GET', null, undefined, 503],
    ['/job/job%2F1', 'GET', { status: 'succeeded', counts: [
      { schema: 'public', table: 'orders', source: 7, bronze: 7, silver: 7 },
    ] }],
    ['', 'GET', { sources: [{
      id: 'source-1', name: 'Warehouse', latestVersion: 1, status: 'active', cdcCapability: 'supported', tables: [],
    }] }],
  ];

  await fixtures(t, view, entries).ready;
  assert.equal(view.children[0].attributes.get('lang'), 'ko');
  click(view, '연결 추가');
  assert.equal(view.querySelectorAll('select').length, 1, 'TLS is the only connection selector');
  const password = writeConnection(view);
  click(view, '연결 확인 및 테이블 검색');
  assert.equal(password.value, '');
  await until(() => view.textContent.includes('연결에 실패했습니다'));
  assert.equal(control(view, '사용자 이름').value, '');
  assert.equal(control(view, '비밀번호').value, '');
  assert.doesNotMatch(view.textContent, /fixture-password/);
  writeConnection(view);
  click(view, '연결 확인 및 테이블 검색');
  await until(() => view.textContent.includes('테이블을 검색하지 못했습니다'));
  click(view, '테이블 다시 검색');
  await until(() => view.textContent.includes('public.refunds'));
  assert.match(view.textContent, /CDC 지원 여부: 지원/);
  assert.match(view.textContent, /PUBLIC에서 TEMP 권한을 상속/);
  click(view, '선택한 테이블 검사');
  assert.match(view.textContent, /테이블을 하나 이상/);
  chooseTables(view, 0, 1);
  click(view, '선택한 테이블 검사');
  await until(() => view.textContent.includes('timestamptz'));
  const select = view.querySelectorAll('select');
  const values = ['incremental', 'order_id', 'updated_at', 'cdc', 'order_id', ''];
  for (let index = 0; index < values.length; index++) {
    if (index === 2) {
      click(view, '관계 및 업무 정의로');
      assert.match(view.textContent, /시간 열을 선택/);
    }
    select[index].value = values[index];
    select[index].dispatch('change');
  }
  click(view, '관계 및 업무 정의로');
  click(view, '관계 추가');
  input(view, '출발 열', '2');
  input(view, '대상 열', '0');
  input(view, '관계 설명', ' 환불 대상 주문 ');
  click(view, '업무 정의 추가');
  input(view, '적용 대상', '1');
  input(view, '업무 용어', ' 주문 번호 ');
  input(view, '정의', '주문 식별자');
  click(view, '설정 검토');
  assert.match(view.textContent, /환불 대상 주문/);
  assert.match(view.textContent, /현재 CDC와 증분 모드는 설정으로 저장됩니다/);
  assert.equal(findButton(view, '연결 등록').disabled, true);
  click(view, '설정 검증');
  await until(() => view.textContent.includes('선택한 키 또는 시간 열'));
  assert.doesNotMatch(view.textContent, /Internal fixture error/);
  await validate(view);
  click(view, '연결 등록');
  await until(() => view.textContent.includes('같은 요청을 다시 시도'));
  assert.equal(findButton(view, '취소').disabled, true);
  click(view, '연결 등록');
  await until(() => view.querySelectorAll('progress').some(element => element.value === 42));
  await until(() => view.textContent.includes('작업 상태를 확인하지'));
  click(view, '상태 다시 확인');
  await until(() => view.textContent.includes('작업 완료'));
  assert.match(view.textContent, /첫 적재 행 수 대조.*public\.orders777/);
  click(view, '목록으로');
  await until(() => view.textContent.includes('상태: 연결됨 · 현재 버전: 1'));
});

test('loads read-only history and submits all five changes through the fixed route', async t => {
  const view = createView();
  const id = 'source/opaque';
  const orders = { ...snapshot, schema: order.schema, name: order.name };
  const refunds = { ...snapshot, objectId: 'refunds', schema: refund.schema, name: refund.name };
  const changes = [
    { action: 'add', tables: [{ ...snapshot, objectId: 'refunds' }], relations: [], terms: [] },
    { action: 'remove', objectIds: ['refunds'] },
    { action: 'change_mode', table: { ...snapshot, mode: 'incremental', keyColumn: 'order_id', timeColumn: 'updated_at' } },
    { action: 'suspend' },
    { action: 'resume' },
  ];
  const state = (latestVersion, tables = [orders], status = 'active') => ({
    sources: [{ id, name: 'Warehouse', latestVersion, status, cdcCapability: 'unsupported', tables }],
  });
  const entries = [
    ['', 'GET', state(2)],
    ['/history/source%2Fopaque', 'GET', { versions: [
      { version: 2, action: 'add', createdAt: '2026-12-07' },
      { version: 1, action: 'connect', createdAt: '2026-12-01' },
    ] }],
    ['', 'GET', state(2)],
  ];

  for (const [offset, change] of changes.entries()) {
    const baseVersion = offset + 2;
    const context = { sourceId: id, baseVersion };
    const config = { ...context, ...change };
    if (change.action === 'add') {
      entries.push(['/discover', 'POST', discovery, matchPayload(context)]);
      entries.push(['/inspect', 'POST', { objects: [inspectedRefund] },
        matchPayload({ ...context, objectIds: ['refunds'] })]);
    }
    if (change.action === 'change_mode') {
      entries.push(['/inspect', 'POST', { objects: [inspectedOrder] },
        matchPayload({ ...context, objectIds: ['orders'] })]);
    }

    const validationId = 'validated-' + baseVersion;
    const jobId = 'job-' + baseVersion;
    entries.push(['/validate', 'POST', { validationId }, matchPayload(config)]);
    entries.push(['/change', 'POST', { jobId }, (payload, init) => {
      assert.deepEqual(payload, { ...config, validationId });
      assert.ok(init.headers['Idempotency-Key']);
    }]);
    entries.push(['/job/' + jobId, 'GET', { status: 'succeeded' }]);
    const tables = change.action === 'add' ? [orders, refunds]
      : offset > 1 ? [{ ...orders, ...changes[2].table }] : [orders];
    entries.push(['', 'GET', state(baseVersion + 1, tables, change.action === 'suspend' ? 'suspended' : 'active')]);
  }

  await fixtures(t, view, entries).ready;
  click(view, '버전 이력');
  await until(() => view.textContent.includes('버전 1 · 연결 등록'));
  assert.deepEqual(view.querySelectorAll('button').map(button => button.text), ['목록으로']);
  click(view, '목록으로');
  await until(() => view.textContent.includes('현재 버전: 2'));
  assert.match(view.textContent, /CDC 지원 여부: 미지원/);

  async function saveChange(version) {
    await validate(view);
    click(view, '새 버전 저장');
    await until(() => view.textContent.includes('작업 완료'));
    click(view, '목록으로');
    await until(() => view.textContent.includes('현재 버전: ' + version));
  }

  click(view, '테이블 추가');
  await until(() => view.textContent.includes('public.refunds'));
  assert.doesNotMatch(view.textContent, /public.orders/);
  chooseTables(view, 0);
  click(view, '선택한 테이블 검사');
  await until(() => view.textContent.includes('수집 모드'));
  assert.doesNotMatch(control(view, '수집 모드').textContent, /CDC/);
  click(view, '관계 및 업무 정의로');
  click(view, '설정 검토');
  await saveChange(3);

  click(view, '테이블 제거');
  chooseTables(view, 1);
  click(view, '제거 검토');
  await saveChange(4);

  click(view, '수집 모드 변경');
  chooseTables(view, 0);
  click(view, '선택한 테이블 검사');
  await until(() => view.textContent.includes('시간 열'));
  click(view, '변경 검토');
  assert.match(view.textContent, /설정을 변경/);
  input(view, '수집 모드', 'incremental');
  input(view, '키 열', 'order_id');
  input(view, '시간 열', 'updated_at');
  click(view, '변경 검토');
  await saveChange(5);

  click(view, '일시 중지');
  await saveChange(6);
  assert.match(view.textContent, /상태: 일시 중지/);
  click(view, '다시 시작');
  await saveChange(7);
  assert.match(view.textContent, /상태: 연결됨/);
});

test('clears credentials on back navigation and aborts an in-flight probe on unmount', async () => {
  const view = createView();
  let completeProbe;
  let probeSignal;
  const paths = [];
  const wizard = mount(view, {
    administrator: true,
    request(path, init) {
      paths.push(path);
      if (path === api) return { ok: true, json: () => ({ sources: [] }) };
      if (path === api + '/discover') return { ok: true, json: () => discovery };
      assert.equal(path, api + '/probe');
      probeSignal = init.signal;
      return new Promise(resolve => { completeProbe = resolve; });
    },
  });

  await wizard.ready;
  click(view, '연결 추가');
  const firstPassword = writeConnection(view);
  click(view, '연결 확인 및 테이블 검색');
  assert.equal(firstPassword.value, '');
  completeProbe({ ok: true, json: () => ({ probeId: 'probe-1', cdcCapability: 'unknown' }) });
  await until(() => view.textContent.includes('public.orders'));
  assert.match(view.textContent, /CDC 지원 여부: 확인되지 않음/);
  click(view, '이전');
  assert.equal(control(view, '사용자 이름').value, '');
  assert.equal(control(view, '비밀번호').value, '');
  const secondPassword = writeConnection(view);
  click(view, '연결 확인 및 테이블 검색');
  assert.equal(secondPassword.value, '');
  wizard.destroy();
  assert.equal(probeSignal.aborted, true);
  completeProbe({ ok: true, json: () => ({ probeId: 'late-probe' }) });
  await delay(0);
  assert.deepEqual(paths, [api, api + '/probe', api + '/discover', api + '/probe']);
  assert.deepEqual(view.children, []);
});

test('reloads after a stale change and displays a terminal job failure', async t => {
  const view = createView();
  const original = {
    id: 'opaque', name: 'Warehouse', latestVersion: 3, status: 'active', cdcCapability: 'unknown', tables: [],
  };
  const stale = { sourceId: original.id, baseVersion: 3, action: 'suspend' };
  const fresh = { ...stale, baseVersion: 4, action: 'resume' };
  const entries = [
    ['', 'GET', { sources: [original] }],
    ['/validate', 'POST', { validationId: 'old-validation' }, matchPayload(stale)],
    ['/change', 'POST', null, matchPayload({ ...stale, validationId: 'old-validation' }), 409],
    ['', 'GET', { sources: [{ ...original, latestVersion: 4, status: 'suspended' }] }],
    ['/validate', 'POST', { validationId: 'new-validation' }, matchPayload(fresh)],
    ['/change', 'POST', { jobId: 'resume-job' }, matchPayload({ ...fresh, validationId: 'new-validation' })],
    ['/job/resume-job', 'GET', { status: 'failed', code: 'permission_denied' }],
  ];

  await fixtures(t, view, entries).ready;
  click(view, '일시 중지');
  await validate(view);
  click(view, '새 버전 저장');
  await until(() => view.textContent.includes('최신 연결 목록 불러오기'));
  assert.match(view.textContent, /다른 변경으로 버전이 바뀌었습니다/);
  assert.ok(view.querySelectorAll('button').every(element => element.text !== '새 버전 저장'));
  click(view, '최신 연결 목록 불러오기');
  await until(() => view.textContent.includes('현재 버전: 4'));
  click(view, '다시 시작');
  await validate(view);
  click(view, '새 버전 저장');
  await until(() => view.textContent.includes('데이터베이스 권한을 확인'));
  assert.match(view.textContent, /작업 실패/);
  click(view, '설정 다시 검토');
  assert.equal(findButton(view, '새 버전 저장').disabled, true);
});

test('shows verified baseline time, unavailable ongoing lag, and sanitized retained failures', async t => {
  const view = createView();
  const verifiedAt = '2026-12-07T01:02:03.456+00:00';
  const stored = {
    id: 'warehouse', name: 'Warehouse', latestVersion: 3, status: 'failed', cdcCapability: 'supported',
    tables: [{ ...order, mode: 'cdc' }], lastVerifiedCollectionAt: verifiedAt, ongoingCollectionLagSeconds: null,
  };
  const legacy = {
    id: 'legacy', name: 'Legacy', latestVersion: 1, status: 'active', tables: [],
  };
  const wizard = fixtures(t, view, [
    ['', 'GET', { sources: [{ ...stored, collectionFailureCode: 'bronze_failed' }, legacy] }],
    ['', 'GET', { sources: [{ ...stored, collectionFailureCode: 'private driver exception' }] }],
  ]);
  await wizard.ready;
  const [time] = view.querySelectorAll('time');
  assert.equal(time.attributes.get('datetime'), '2026-12-07T01:02:03.456Z');
  assert.match(view.textContent, /마지막 검증 수집 시각: 2026-12-07 01:02:03 UTC · 첫 스냅샷/);
  assert.match(view.textContent, /마지막 검증 수집 시각: 확인되지 않음/);
  assert.match(view.textContent, /지속 수집 지연: 확인 불가 \(검증된 수집 기준점 없음\)/);
  assert.match(view.textContent, /최근 수집 오류: Bronze 첫 적재 또는 검증에 실패했습니다/);
  assert.match(view.textContent, /현재 CDC와 증분 모드는 설정으로 저장됩니다/);
  click(view, '목록 새로고침');
  await until(() => view.textContent.includes('최근 수집 오류: 첫 적재를 완료하지 못했습니다.'));
  assert.doesNotMatch(view.textContent, /private driver exception/);
});

const ownedDestination = {
  name: 'Fixture warehouse', tab: 'mart', host: 'warehouse.fixture.test',
  port: 5432, database: 'warehouse', tls: 'verify-full', address: '192.0.2.15',
};

function ownedFixture(view, register, resolve = () => ({ resolutionId: 'fixture-pin', address: '192.0.2.15' })) {
  const calls = [];
  const connected = [];
  const wizard = mountOwned(view, {
    tab: 'mart',
    destinations: [ownedDestination, { ...ownedDestination, tab: 'operational', tls: 'disable' }],
    async request(path, signal, body) {
      calls.push({ path, signal, body });
      if (path === '/api/explorer/resolve') return resolve();
      return register();
    },
    onCancel: () => wizard.destroy(),
    onConnected: result => connected.push(result),
  });
  return { wizard, calls, connected };
}

async function confirmOwnedPin(view) {
  input(view, '허용된 접속 대상', '0');
  click(view, '접속 주소 확인');
  await until(() => view.textContent.includes('확정할 IP 주소'));
  click(view, '이 주소로 계속');
}

test('owned address resolution requires the exact destination and confirmation before credentials', async () => {
  const view = createView();
  const result = { status: 'connected', id: 'fixture-saved', tls: 'verify-full', warnings: [] };
  const { wizard, calls, connected } = ownedFixture(view, () => result);
  assert.equal(control(view, 'TLS').value, 'verify-full');
  assert.deepEqual(control(view, 'TLS').children.map(option => option.value), ['verify-full']);
  assert.equal(control(view, '탭').value, 'mart');
  input(view, '연결 이름', 'My warehouse');
  input(view, '호스트', ownedDestination.host);
  input(view, '데이터베이스', ownedDestination.database);
  input(view, '포트', '5432.5');
  click(view, '접속 주소 확인');
  assert.equal(calls.length, 0);
  assert.match(view.textContent, /허용된 호스트/);
  input(view, '포트', '5432');
  click(view, '접속 주소 확인');
  await until(() => view.textContent.includes('확정할 IP 주소 192.0.2.15'));
  assert.equal(view.querySelectorAll('input').some(node => node.type === 'password'), false);
  assert.equal(calls.length, 1);
  assert.deepEqual(calls[0].body, {
    name: 'My warehouse', engine: 'postgres', tab: 'mart', host: ownedDestination.host,
    port: 5432, database: 'warehouse', tls: 'verify-full',
  });
  click(view, '이 주소로 계속');
  assert.equal(calls.length, 1);
  const username = input(view, '사용자 이름', 'fixture-user');
  const password = input(view, '비밀번호', 'fixture-password');
  click(view, '연결 등록');
  assert.equal(username.value, '');
  assert.equal(password.value, '');
  await until(() => connected.length === 1);
  assert.deepEqual(calls[1].body, {
    resolutionId: 'fixture-pin', username: 'fixture-user', password: 'fixture-password', caPem: null,
  });
  assert.doesNotMatch(view.textContent, /fixture-user|fixture-password|fixture-pin/);
  wizard.destroy();
});

test('owned private CA upload is bounded and registration errors clear secrets', async () => {
  const view = createView();
  const { wizard, calls } = ownedFixture(view, () => {
    throw Object.assign(new Error('fixture-password and secret CA content'), { code: 'invalid_ca' });
  });
  await confirmOwnedPin(view);
  input(view, '인증 기관', 'private');
  const file = control(view, 'CA 인증서 (PEM, 최대 16 KiB)');
  assert.equal(file.type, 'file');
  assert.equal(file.disabled, false);
  file.files = [{ size: 16 * 1024 + 1, text() { assert.fail('Oversized file was read'); } }];
  input(view, '사용자 이름', 'fixture-user');
  input(view, '비밀번호', 'fixture-password');
  click(view, '연결 등록');
  assert.equal(calls.length, 1);
  assert.match(view.textContent, /16 KiB 이하/);

  const pem = '-----BEGIN CERTIFICATE-----\nZml4dHVyZQ==\n-----END CERTIFICATE-----';
  file.files = [{ size: pem.length, async text() { return pem; } }];
  const username = input(view, '사용자 이름', 'fixture-user');
  const password = input(view, '비밀번호', 'fixture-password');
  click(view, '연결 등록');
  await until(() => view.textContent.includes('PEM CA 인증서를 확인해 주세요.'));
  assert.equal(calls[1].body.caPem, pem);
  assert.equal(username.value, '');
  assert.equal(password.value, '');
  assert.equal(file.value, '');
  assert.doesNotMatch(view.textContent, /fixture-password|secret CA content|BEGIN CERTIFICATE/);
  assert.ok(findButton(view, '접속 주소 확인'));
  wizard.destroy();
});

test('canceling an owned registration aborts it and discards the late reply', async () => {
  const view = createView();
  let complete;
  const { calls, connected } = ownedFixture(view, () => new Promise(resolve => { complete = resolve; }));
  await confirmOwnedPin(view);
  const username = input(view, '사용자 이름', 'fixture-user');
  const password = input(view, '비밀번호', 'fixture-password');
  click(view, '연결 등록');
  click(view, '취소');
  assert.equal(calls[1].signal.aborted, true);
  assert.equal(username.value, '');
  assert.equal(password.value, '');
  complete({ status: 'connected', id: 'fixture-saved' });
  await delay(0);
  assert.deepEqual(connected, []);
  assert.equal(view.children.length, 0);
});
