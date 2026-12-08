// Connection wizard controls shared by the legacy admin and viewer-owned flows.
// DBExplorerSourceWizard.mount(container, { administrator: true, request })
// request(path, init) is the shell's same-origin CSRF wrapper, returning a Fetch
// Response. The mount returns { ready, destroy }; call destroy on shell unmount.
//
// Proposed JSON contract, relative to /api/admin/sources:
// GET  (base path)         -> { sources: [Source] }
// GET  /history/:sourceId  -> { versions: [Version] }
// GET  /job/:jobId         -> { status: 'queued'|'running'|'succeeded'|'failed', percent?, code? }
// POST /probe              { connection: { engine: 'postgres', name, host, port: number,
//                                          database, username, password, tls: 'require'|'disable' } }
//                          -> { probeId, cdcCapability }
// POST /discover           Context -> { objects: [{ id, schema, name }] } (PostgreSQL tables)
// POST /inspect            { ...Context, objectIds } -> { objects: [{ id, columns: [{ name, type, nullable }] }] }
// POST /validate           Connect | Change -> { validationId }
// POST /connect            { ...Connect, validationId } -> { jobId }
// POST /change             { ...Change, validationId } -> { jobId }
//
// Context = { probeId } for onboarding, or { sourceId, baseVersion } for an existing connection.
// Connect = { name, probeId, tables: [Table], relations: [Relation], terms: [Term] }.
// Change = { sourceId, baseVersion, action, ...fields }; fields by action:
//   add         { tables: [Table], relations: [Relation], terms: [Term] }
//   remove      { objectIds: [string] }
//   change_mode { table: Table }
//   suspend     {}
//   resume      {}
// Table = { objectId, mode: 'cdc'|'incremental'|'snapshot', keyColumn: string|null, timeColumn: string|null }.
// Relation = { fromObjectId, fromColumn, toObjectId, toColumn, definition }.
// Term = { objectId, column: string|null, term, definition }.
// Source = { id, name, latestVersion, status, cdcCapability, tables: [Table & { schema, name }], stoppedTables }.
// Collection status: lastVerifiedCollectionAt (UTC timestamp or null), collectionFailureCode
// (sanitized code or null), and ongoingCollectionLagSeconds (null without a verified watermark).
// Version = { version, action: 'connect'|'add'|'remove'|'change_mode'|'suspend'|'resume', createdAt, actor }.
// IDs are opaque strings and version numbers are integers. Source status is one of
// 'connecting', 'active', 'suspended', 'degraded', 'failed'. cdcCapability is one of
// 'supported', 'unsupported', 'unknown'. Optional job/error code: 'cdc_unavailable',
// 'invalid_columns', 'probe_expired', 'permission_denied', 'connection_failed'.
// Validation errors return HTTP 422 with optional { code } from the same set.
// The backend enforces admin/CSRF, guards the observed baseVersion atomically (409),
// binds a short-lived validation ID to the exact payload and caller, and omits
// credentials from responses and logs. For retained connections it resolves credentials
// server-side. Each accepted mutation creates a new version. Removing tables also
// removes relations and terms that reference those tables in the new version.
// Both mutation routes accept Idempotency-Key scoped to caller and route. An
// identical retry returns the original job ID, including after validation expires.

(function (root) {
  'use strict';

  const api = '/api/admin/sources';
  const modes = { cdc: 'CDC', incremental: '증분 수집', snapshot: '스냅샷' };
  const capabilities = { supported: '지원', unsupported: '미지원', unknown: '확인되지 않음' };
  const sourceStates = { connecting: '연결 중', active: '연결됨', suspended: '일시 중지', degraded: '일부 오류', failed: '실패' };
  const jobStates = { queued: '작업 대기 중', running: '작업 진행 중', succeeded: '작업 완료', failed: '작업 실패' };
  const operations = {
    connect: '연결 등록', add: '테이블 추가', remove: '테이블 제거',
    change_mode: '수집 모드 변경', suspend: '일시 중지', resume: '다시 시작',
  };
  const diagnostics = {
    cdc_unavailable: '이 연결에서 CDC를 사용할 수 없습니다.',
    invalid_columns: '선택한 키 또는 시간 열을 다시 확인해 주세요.',
    probe_expired: '연결 확인이 만료되었습니다. 연결을 다시 확인해 주세요.',
    permission_denied: '데이터베이스 권한을 확인해 주세요.',
    connection_failed: 'PostgreSQL 연결에 실패했습니다.',
    read_only_required: '쓰기 권한이 있는 계정은 연결할 수 없습니다.',

    writer_role: '쓰기 권한이 있는 계정은 연결할 수 없습니다.',
    unregistered_target: '설치에 등록되지 않은 접속 대상입니다.',
    no_readable_tables: '이 계정이 읽을 수 있는 테이블이 없습니다.',
    timeout: 'PostgreSQL 응답 시간이 초과되었습니다.',
    source_read_failed: '원천 스냅샷을 읽지 못했습니다.',
    bronze_failed: 'Bronze 첫 적재 또는 검증에 실패했습니다.',
    silver_failed: 'Silver 첫 적재 또는 검증에 실패했습니다.',
    first_load_failed: '첫 적재를 완료하지 못했습니다.',
  };
  const baselineOnly = '현재 CDC와 증분 모드는 설정으로 저장됩니다. 지원되는 적재 작업은 첫 스냅샷입니다.';
  const steps = ['연결', '테이블 선택', '열 및 수집 설정', '관계 및 업무 정의', '검증 및 저장'];
  let instanceCount = 0;

  function labelFor(labels, value, fallback = '확인되지 않음') {
    return Object.hasOwn(labels, value) ? labels[value] : fallback;
  }

  function pathId(id) {
    if (typeof id !== 'string' || !id || id === '.' || id === '..') throw new Error();
    return encodeURIComponent(id);
  }

  function controls(doc, defaultParent, canSubmit) {
    function node(tag, value, parent = defaultParent()) {
      const element = doc.createElement(tag);
      if (value !== undefined) element.textContent = value;
      parent.append(element);
      return element;
    }

    function button(label, action, parent = defaultParent(), primary = false, disabled = false) {
      const element = node('button', label, parent);
      element.type = 'button';
      element.disabled = disabled;
      if (primary) element.className = 'source-wizard__primary';
      element.addEventListener('click', action);
      return element;
    }

    function field(parent, label, { options, type = 'text', value = '', required = false, update } = {}) {
      const wrapper = node('label', label, parent);
      const element = node(options ? 'select' : 'input', undefined, wrapper);
      // Keep the accessible label independent of the option text inside the control.
      element.setAttribute('aria-label', label);
      if (options) {
        for (const [key, title] of options) node('option', title, element).value = key;
      } else {
        element.type = type;
      }
      element.required = required;
      element.value = value;
      if (update) element.addEventListener(options ? 'change' : 'input', () => update(element.value));
      return element;
    }

    function actions(parent = defaultParent()) {
      const row = node('div', undefined, parent);
      row.className = 'source-wizard__actions';
      return row;
    }

    function formAction(form, label, submit, parent = form) {
      const element = node('button', label, actions(parent));
      element.type = 'submit';
      element.className = 'source-wizard__primary';
      form.addEventListener('submit', event => {
        event.preventDefault();
        if (canSubmit(form)) submit();
      });
      return element;
    }

    return { node, button, field, actions, formAction };
  }

  function mount(container, { administrator, request, pollIntervalMs = 1000 } = {}) {
    if (administrator !== true) return null;
    if (typeof request !== 'function') throw new TypeError('관리자 셸의 요청 함수가 필요합니다.');

    const doc = container.ownerDocument;
    const view = doc.createElement('section');
    const prefix = 'source-wizard-' + ++instanceCount;
    const controller = new AbortController();
    let disposed = false;
    let timer;
    let busy = false;
    let page = 'sources';
    let step = 0;
    let message = '';
    let error = '';
    let sources = [];
    let source;
    let versions = [];
    let draft;
    let job;
    let status;
    let feedback;
    let body;

    view.className = 'source-wizard';
    view.setAttribute('lang', 'ko');
    view.setAttribute('aria-labelledby', prefix + '-heading');
    container.append(view);

    const { node, button, field, actions, formAction } = controls(doc, () => body, () => !busy && !disposed);

    function report(issue = '') {
      error = issue;
      feedback.textContent = issue;
    }

    function render(focus = true) {
      if (disposed) return;
      view.replaceChildren();
      view.setAttribute('aria-busy', String(busy));
      const heading = node('h2', 'PostgreSQL 데이터 소스', view);
      heading.id = prefix + '-heading';
      status = node('p', message, view);
      status.className = 'source-wizard__status';
      status.setAttribute('role', 'status');
      feedback = node('p', error, view);
      feedback.className = 'source-wizard__error';
      feedback.setAttribute('role', 'alert');
      body = node('div', undefined, view);
      if (page === 'sources') renderSources();
      if (page === 'history') renderHistory();
      if (page === 'wizard') renderWizard();
      if (page === 'progress') renderProgress();
      if (focus) {
        const target = body.querySelectorAll('h3')[0] || heading;
        target.tabIndex = -1;
        target.focus();
      }
    }

    function setBusy(value) {
      busy = value;
      view.setAttribute('aria-busy', String(value));
      const selector = value ? 'button, input, select' : '[data-wizard-pending]';
      for (const control of view.querySelectorAll(selector)) {
        if (value && !control.disabled) {
          control.disabled = true;
          control.setAttribute('data-wizard-pending', '');
        } else if (!value) {
          control.disabled = false;
          control.removeAttribute('data-wizard-pending');
        }
      }
    }

    function call(path, payload, headers) {
      const init = { method: payload === undefined ? 'GET' : 'POST', signal: controller.signal };
      if (payload !== undefined) {
        init.headers = { 'Content-Type': 'application/json', ...headers };
        init.body = JSON.stringify(payload);
      }
      return Promise.resolve(request(api + path, init)).then(async response => {
        controller.signal.throwIfAborted();
        if (!response.ok) {
          const failure = new Error();
          failure.status = response.status;
          // Map known safe codes to local text; never render server diagnostics.
          if (response.status === 422) {
            const data = await Promise.resolve().then(() => response.json()).catch(() => null);
            const code = path === '/probe' ? data?.error : data?.code;
            if (typeof code === 'string' && Object.hasOwn(diagnostics, code)) failure.code = code;
          }
          throw failure;
        }
        const data = await response.json();
        controller.signal.throwIfAborted();
        return data;
      });
    }

    async function run(work, failureMessage, focus = true) {
      if (busy || disposed) return false;
      report();
      setBusy(true);
      let succeeded = false;
      try {
        await work();
        succeeded = true;
      } catch (failure) {
        if (!disposed) {
          report(failure?.status === 409
            ? '다른 변경으로 버전이 바뀌었습니다. 목록을 새로고침해 주세요.'
            : labelFor(diagnostics, failure?.code, failureMessage));
        }
      } finally {
        if (!disposed) {
          setBusy(false);
          if (succeeded) render(focus);
        }
      }
      return succeeded && !disposed;
    }

    function showSources(notice = '') {
      return run(async () => {
        const data = await call('');
        sources = data.sources;
        source = draft = job = null;
        page = 'sources';
        message = notice || (sources.length ? '' : '등록된 연결이 없습니다.');
      }, '연결 목록을 불러오지 못했습니다. 다시 시도해 주세요.');
    }

    function showHistory(item) {
      return run(async () => {
        const data = await call('/history/' + pathId(item.id));
        versions = data.versions;
        source = item;
        page = 'history';
        message = '';
      }, '버전 이력을 불러오지 못했습니다.');
    }

    function cdcStatus(capability, parent = body) {
      node('p', 'CDC 지원 여부: ' + labelFor(capabilities, capability), parent);
    }

    function renderCollectionStatus(item, entry) {
      const timestamp = typeof item.lastVerifiedCollectionAt === 'string' ? Date.parse(item.lastVerifiedCollectionAt) : NaN;
      const lastVerified = node('p', '마지막 검증 수집 시각: ', entry);
      if (Number.isFinite(timestamp)) {
        const iso = new Date(timestamp).toISOString();
        const time = node('time', iso.slice(0, 19).replace('T', ' ') + ' UTC · 첫 스냅샷', lastVerified);
        time.setAttribute('datetime', iso);
      } else {
        node('span', '확인되지 않음', lastVerified);
      }
      const lag = item.ongoingCollectionLagSeconds;
      node('p', '지속 수집 지연: ' + (Number.isSafeInteger(lag) && lag >= 0
        ? lag + '초' : '확인 불가 (검증된 수집 기준점 없음)'), entry);
      if (item.collectionFailureCode || item.status === 'failed') {
        node('p', '최근 수집 오류: ' + labelFor(diagnostics, item.collectionFailureCode, diagnostics.first_load_failed), entry);
      }
      if (item.tables.some(table => table.mode === 'cdc' || table.mode === 'incremental')) {
        node('p', baselineOnly, entry);
      }
    }

    function renderSources() {
      const row = actions();
      button('연결 추가', () => start('connect'), row, true);
      button('목록 새로고침', () => showSources(), row);
      for (const item of sources) {
        const entry = node('section');
        entry.className = 'source-wizard__source';
        node('h3', item.name, entry);
        node('p', '상태: ' + labelFor(sourceStates, item.status) + ' · 현재 버전: ' + item.latestVersion, entry);
        cdcStatus(item.cdcCapability, entry);
        renderCollectionStatus(item, entry);
        const tables = node('ul', undefined, entry);
        for (const table of item.tables) {
          node('li', tableName(table) + ' · ' + labelFor(modes, table.mode), tables);
        }
        for (const table of item.stoppedTables || []) {
          node('li', tableName(table) + ' · 원천 중지', tables);
        }
        const row = actions(entry);
        button('버전 이력', () => showHistory(item), row);
        button(operations.add, () => start('add', item), row);
        button(operations.remove, () => start('remove', item), row, false, !item.tables.length);
        button(operations.change_mode, () => start('change_mode', item), row, false, !item.tables.length);
        const toggle = item.status === 'suspended' ? 'resume' : 'suspend';
        button(operations[toggle], () => start(toggle, item), row);
      }
    }

    function renderHistory() {
      node('h3', source.name + ' 버전 이력');
      if (!versions.length) node('p', '버전 이력이 없습니다.');
      const list = node('ol');
      for (const entry of versions) {
        node('li', '버전 ' + entry.version + ' · ' + labelFor(operations, entry.action)
          + (entry.createdAt ? ' · ' + entry.createdAt : '') + (entry.actor ? ' · ' + entry.actor : ''), list);
      }
      button('목록으로', () => showSources());
    }

    function start(action, item = null) {
      source = item;
      draft = {
        action, name: '', connection: { host: '', port: '', database: '', tls: 'require' },
        cdcCapability: item?.cdcCapability, objects: [], selected: new Set(),
        columns: new Map(), tables: new Map(), relations: [], terms: [],
        validationId: null, saveKey: null, stale: false,
      };
      page = 'wizard';
      const directlyReview = action === 'suspend' || action === 'resume';
      if (action === 'remove' || action === 'change_mode') {
        draft.objects = item.tables.map(table => ({ id: table.objectId, schema: table.schema, name: table.name }));
      }
      move(action === 'connect' ? 0 : directlyReview ? 4 : 1);
      if (action === 'add') discover();
    }

    function move(target) {
      step = target;
      error = '';
      message = '';
      draft.validationId = draft.saveKey = null;
      render();
    }

    function context() {
      return source ? { sourceId: source.id, baseVersion: source.latestVersion } : { probeId: draft.probeId };
    }

    function tableName(table) {
      return table.schema ? table.schema + '.' + table.name : table.name;
    }

    function objectName(id) {
      return tableName(draft.objects.find(item => item.id === id));
    }

    function renderWizard() {
      const { action } = draft;
      node('h3', source ? source.name + ' · ' + operations[action] : 'PostgreSQL 연결 등록');
      if (action === 'connect' || action === 'add') {
        const stepList = node('ol');
        stepList.className = 'source-wizard__steps';
        for (const [index, label] of steps.entries()) {
          if (action === 'add' && index === 0) continue;
          const item = node('li', label, stepList);
          if (index === step) item.setAttribute('aria-current', 'step');
        }
      }
      if (step > 0) cdcStatus(draft.cdcCapability);
      if (action === 'connect' && step > 0 && draft.probeId) {
        node('p', '접속 성공 · 쓰기 권한 없음');
      }
      if (step === 0) renderConnection();
      if (step === 1) renderSelection();
      if (step === 2) renderInspection();
      if (step === 3) renderDefinitions();
      if (step === 4) renderReview();
      const row = actions();
      if (step > 1 && !['suspend', 'resume'].includes(action) && !draft.saveKey) {
        const previous = step === 4 && action === 'remove' ? 1
          : step === 4 && action === 'change_mode' ? 2 : step - 1;
        button('이전', () => move(previous), row);
      }
      if (step === 1 && action === 'connect') button('이전', () => move(0), row);
      button('취소', () => {
        draft = source = null;
        page = 'sources';
        message = error = '';
        render();
      }, row, false, !!draft.saveKey);
    }

    function renderConnection() {
      const form = node('form');
      const connection = draft.connection;
      field(form, '연결 이름', { value: draft.name, required: true, update: value => { draft.name = value; } });
      for (const [key, label] of [['host', '호스트'], ['port', '포트'], ['database', '데이터베이스']]) {
        const input = field(form, label, {
          value: connection[key], type: key === 'port' ? 'number' : 'text',
          required: key !== 'port', update: value => { connection[key] = value; },
        });
        if (key === 'port') {
          input.min = '1';
          input.max = '65535';
          input.placeholder = '5432';
        }
      }
      const username = field(form, '사용자 이름', { required: true });
      username.autocomplete = 'off';
      const password = field(form, '비밀번호', { type: 'password' });
      password.autocomplete = 'off';
      field(form, 'TLS', {
        options: [['require', 'TLS: 인증서와 호스트 이름 검증 (verify-full)'], ['disable', 'TLS 없음 — 사전 허용된 사설 경로만']],
        value: connection.tls, update: value => { connection.tls = value; },
      });
      const readerGuide = node('details', undefined, form);
      node('summary', '읽기 전용 계정 만들기 (DB 소유자용 예시)', readerGuide);
      node('p', 'DB·스키마·테이블 이름은 허용할 대상으로 바꾸세요. 비밀번호는 소유자의 안전한 절차로 설정하세요. PUBLIC의 TEMP/CREATE 및 상속·소유권은 별도로 점검해야 하며 이 예시는 현재 권한을 변경하지 않습니다.', readerGuide);
      node('pre', 'CREATE ROLE explorer_reader LOGIN;\nGRANT CONNECT ON DATABASE example_db TO explorer_reader;\nGRANT USAGE ON SCHEMA example_schema TO explorer_reader;\nGRANT SELECT ON TABLE example_schema.example_table TO explorer_reader;', readerGuide);
      formAction(form, '연결 확인 및 테이블 검색', () => {
        draft.name = draft.name.trim();
        connection.host = connection.host.trim();
        connection.database = connection.database.trim();
        if (!draft.name || !connection.host || !connection.database || !username.value.trim()) {
          report('연결 이름, 호스트, 데이터베이스, 사용자 이름을 입력해 주세요.');
          return;
        }
        let transientUsername = username.value;
        let transientPassword = password.value;
        username.value = password.value = '';
        run(async () => {
          let pending;
          try {
            pending = call('/probe', { connection: {
              ...connection, engine: 'postgres', name: draft.name,
              port: connection.port ? Number(connection.port) : 5432,
              username: transientUsername, password: transientPassword,
            } });
          } finally {
            transientUsername = transientPassword = '';
          }
          const data = await pending;
          pathId(data.probeId);
          draft.probeId = data.probeId;
          draft.cdcCapability = data.cdcCapability;
          draft.publicTemp = Array.isArray(data.warnings) && data.warnings.includes('public_temp_inherited');
          draft.publicLargeObject = Array.isArray(data.warnings) && data.warnings.includes('public_large_object_inherited');
          draft.objects = [];
          draft.selected.clear();
          draft.columns.clear();
          draft.tables.clear();
          draft.relations = [];
          draft.terms = [];
          step = 1;
        }, '연결에 실패했습니다. 사용자 이름과 비밀번호를 다시 입력해 주세요.')
          .then(succeeded => { if (succeeded) discover(); });
      });
    }

    function discover() {
      return run(async () => {
        const data = await call('/discover', context());
        const existing = new Set(source?.tables.map(table => table.objectId));
        draft.objects = data.objects.filter(item => !existing.has(item.id));
        const available = new Set(draft.objects.map(item => item.id));
        draft.selected = new Set([...draft.selected].filter(id => available.has(id)));
        message = [
          draft.publicTemp && '주의: 이 로그인은 PUBLIC에서 TEMP 권한을 상속합니다. 탐색기는 임시 테이블을 만들지 않습니다.',
          draft.publicLargeObject && '주의: 이 로그인은 PUBLIC에서 대형 객체 생성 함수 실행 권한을 상속합니다. 탐색기는 이 함수를 실행하지 않습니다.',
          !draft.objects.length && '선택할 수 있는 테이블이 없습니다.',
        ].filter(Boolean).join(' ');
      }, '테이블을 검색하지 못했습니다. 다시 시도해 주세요.');
    }

    function renderSelection() {
      const form = node('form');
      const group = node('fieldset', undefined, form);
      const action = draft.action;
      node('legend', action === 'remove' ? '제거할 테이블' : '테이블 선택', group);
      for (const item of draft.objects) {
        const wrapper = node('label', undefined, group);
        wrapper.className = 'source-wizard__check';
        const input = node('input', undefined, wrapper);
        input.type = action === 'change_mode' ? 'radio' : 'checkbox';
        if (input.type === 'radio') input.name = prefix + '-mode-table';
        input.checked = draft.selected.has(item.id);
        node('span', tableName(item), wrapper);
        input.addEventListener('change', () => {
          if (input.type === 'radio') draft.selected.clear();
          if (input.checked) draft.selected.add(item.id);
          else draft.selected.delete(item.id);
        });
      }
      if (action === 'add' || action === 'connect') button('테이블 다시 검색', discover, actions(form));
      formAction(form, action === 'remove' ? '제거 검토' : '선택한 테이블 검사', () => {
        if (!draft.selected.size) {
          report('테이블을 하나 이상 선택해 주세요.');
          return;
        }
        if (action === 'remove') move(4);
        else inspect();
      }).disabled = !draft.objects.length;
    }

    function inspect() {
      return run(async () => {
        const data = await call('/inspect', { ...context(), objectIds: [...draft.selected] });
        const columns = new Map(data.objects.map(item => [item.id, item.columns]));
        for (const id of draft.selected) {
          if (!Array.isArray(columns.get(id))) throw new Error();
          if (!draft.tables.has(id)) {
            const saved = source?.tables.find(table => table.objectId === id);
            draft.tables.set(id, {
              objectId: id, mode: saved?.mode ?? 'snapshot',
              keyColumn: saved?.keyColumn ?? null, timeColumn: saved?.timeColumn ?? null,
            });
          }
          const table = draft.tables.get(id);
          const names = new Set(columns.get(id).map(column => column.name));
          if (!names.has(table.keyColumn)) table.keyColumn = null;
          if (!names.has(table.timeColumn)) table.timeColumn = null;
        }
        draft.columns = columns;
        const validTarget = (id, column) => draft.selected.has(id)
          && (column === null || columns.get(id).some(item => item.name === column));
        draft.relations = draft.relations.filter(relation => validTarget(relation.fromObjectId, relation.fromColumn)
          && validTarget(relation.toObjectId, relation.toColumn));
        draft.terms = draft.terms.filter(term => validTarget(term.objectId, term.column));
        message = '';
        step = 2;
      }, '선택한 테이블의 열을 불러오지 못했습니다.');
    }

    function renderInspection() {
      const form = node('form');
      for (const id of draft.selected) {
        const group = node('fieldset', undefined, form);
        node('legend', objectName(id), group);
        const table = draft.tables.get(id);
        const columns = draft.columns.get(id);
        const availableModes = Object.entries(modes).filter(([mode]) => mode !== 'cdc'
          || draft.cdcCapability === 'supported' || table.mode === 'cdc');
        field(group, '수집 모드', {
          options: availableModes, value: table.mode, update: value => { table.mode = value; },
        });
        const columnOptions = [['', '선택 안 함'], ...columns.map(column => [column.name, column.name])];
        for (const [key, label] of [['keyColumn', '키 열'], ['timeColumn', '시간 열']]) {
          field(group, label, { options: columnOptions, value: table[key] ?? '',
            update: value => { table[key] = value || null; } });
        }
        const details = node('details', undefined, group);
        node('summary', '열 정보', details);
        const grid = node('table', undefined, details);
        const headings = node('tr', undefined, node('thead', undefined, grid));
        for (const title of ['열', '자료형', 'NULL 허용']) node('th', title, headings).scope = 'col';
        const rows = node('tbody', undefined, grid);
        for (const column of columns) {
          const row = node('tr', undefined, rows);
          node('td', column.name, row);
          node('td', column.type, row);
          node('td', column.nullable == null ? '미확인' : column.nullable ? '예' : '아니요', row);
        }
      }
      node('p', 'CDC에는 키 열이 필요합니다. 증분 수집에는 키 열과 시간 열이 필요합니다.', form);
      const isChange = draft.action === 'change_mode';
      formAction(form, isChange ? '변경 검토' : '관계 및 업무 정의로', () => {
        for (const id of draft.selected) {
          const table = draft.tables.get(id);
          let issue;
          if (table.mode === 'cdc' && draft.cdcCapability !== 'supported') issue = diagnostics.cdc_unavailable;
          else if (table.mode !== 'snapshot' && !table.keyColumn) issue = '키 열을 선택해 주세요.';
          else if (table.mode === 'incremental' && !table.timeColumn) issue = '시간 열을 선택해 주세요.';
          if (issue) {
            report(objectName(id) + ': ' + issue);
            return;
          }
          if (isChange) {
            const saved = source.tables.find(item => item.objectId === id);
            if (['mode', 'keyColumn', 'timeColumn'].every(key => table[key] === saved[key])) {
              report('수집 모드 또는 열 설정을 변경해 주세요.');
              return;
            }
          }
        }
        move(isChange ? 4 : 3);
      });
    }

    function renderDefinitions() {
      const form = node('form');
      const targets = [...draft.selected].flatMap(id => [
        { id, column: null, label: objectName(id) },
        ...draft.columns.get(id).map(column => ({ id, column: column.name, label: objectName(id) + '.' + column.name })),
      ]);
      const columnTargets = targets.filter(target => target.column !== null);

      function targetField(parent, label, options, id, column, update) {
        field(parent, label, {
          options: options.map((option, index) => [String(index), option.label]),
          value: String(options.findIndex(option => option.id === id && option.column === column)),
          update: value => update(options[Number(value)]),
        });
      }

      for (const [index, relation] of draft.relations.entries()) {
        const group = node('fieldset', undefined, form);
        node('legend', '테이블 관계 ' + (index + 1), group);
        targetField(group, '출발 열', columnTargets, relation.fromObjectId, relation.fromColumn, target => {
          relation.fromObjectId = target.id;
          relation.fromColumn = target.column;
        });
        targetField(group, '대상 열', columnTargets, relation.toObjectId, relation.toColumn, target => {
          relation.toObjectId = target.id;
          relation.toColumn = target.column;
        });
        field(group, '관계 설명', { value: relation.definition, update: value => { relation.definition = value; } });
        button('관계 삭제', () => { draft.relations.splice(index, 1); render(); }, group);
      }

      for (const [index, term] of draft.terms.entries()) {
        const group = node('fieldset', undefined, form);
        node('legend', '업무 정의 ' + (index + 1), group);
        targetField(group, '적용 대상', targets, term.objectId, term.column, target => {
          term.objectId = target.id;
          term.column = target.column;
        });
        field(group, '업무 용어', { value: term.term, required: true, update: value => { term.term = value; } });
        field(group, '정의', { value: term.definition, required: true, update: value => { term.definition = value; } });
        button('업무 정의 삭제', () => { draft.terms.splice(index, 1); render(); }, group);
      }

      const row = actions(form);
      button('관계 추가', () => {
        const [from, to] = columnTargets;
        draft.relations.push({
          fromObjectId: from.id, fromColumn: from.column,
          toObjectId: to.id, toColumn: to.column, definition: '',
        });
        render();
      }, row, false, columnTargets.length < 2);
      button('업무 정의 추가', () => {
        draft.terms.push({ objectId: targets[0].id, column: null, term: '', definition: '' });
        render();
      }, row);
      formAction(form, '설정 검토', () => {
        if (draft.relations.some(relation => relation.fromObjectId === relation.toObjectId
          && relation.fromColumn === relation.toColumn)) {
          report('관계에는 서로 다른 두 열을 선택해 주세요.');
          return;
        }
        if (draft.terms.some(term => !term.term.trim() || !term.definition.trim())) {
          report('업무 용어와 정의를 입력해 주세요.');
          return;
        }
        move(4);
      });
    }

    function payload() {
      const action = draft.action;
      const objectIds = [...draft.selected];
      if (action === 'remove') return { ...context(), action, objectIds };
      if (action === 'suspend' || action === 'resume') return { ...context(), action };
      const tables = objectIds.map(id => draft.tables.get(id));
      if (action === 'change_mode') return { ...context(), action, table: tables[0] };
      const definitions = {
        tables,
        relations: draft.relations.map(relation => ({ ...relation, definition: relation.definition.trim() })),
        terms: draft.terms.map(term => ({ ...term, term: term.term.trim(), definition: term.definition.trim() })),
      };
      return action === 'connect' ? { ...context(), name: draft.name, ...definitions }
        : { ...context(), action, ...definitions };
    }

    function renderReview() {
      const action = draft.action;
      const config = payload();
      if (source) node('p', '현재 버전 ' + source.latestVersion + '에서 새 버전을 생성합니다.');
      else node('h4', draft.name);
      const tables = config.tables || (config.table ? [config.table] : []);
      if (tables.some(table => table.mode === 'cdc' || table.mode === 'incremental')) node('p', baselineOnly);
      const list = tables.length || config.objectIds?.length ? node('ul') : null;
      for (const table of tables) {
        node('li', objectName(table.objectId) + ' · ' + labelFor(modes, table.mode)
          + ' · 키 열: ' + (table.keyColumn ?? '미선택') + ' · 시간 열: ' + (table.timeColumn ?? '미선택'), list);
      }
      for (const id of config.objectIds || []) node('li', objectName(id), list);
      for (const relation of config.relations || []) {
        node('li', objectName(relation.fromObjectId) + '.' + relation.fromColumn + ' → '
          + objectName(relation.toObjectId) + '.' + relation.toColumn
          + (relation.definition ? ' · ' + relation.definition : ''), list);
      }
      for (const term of config.terms || []) {
        node('li', objectName(term.objectId) + (term.column ? '.' + term.column : '')
          + ' · ' + term.term + ': ' + term.definition, list);
      }

      const row = actions();
      if (draft.stale) {
        button('최신 연결 목록 불러오기', () => showSources(), row, true);
        return;
      }
      button('설정 검증', async () => {
        await run(async () => {
          let data;
          try {
            data = await call('/validate', config);
          } catch (failure) {
            if (!disposed && failure.status === 409) draft.stale = true;
            throw failure;
          }
          pathId(data.validationId);
          draft.validationId = data.validationId;
          message = '설정 검증을 완료했습니다.';
        }, '설정을 검증하지 못했습니다. 입력값을 확인해 주세요.');
        if (!disposed && draft?.stale) render();
      }, row, !draft.validationId, !!draft.validationId);
      button(action === 'connect' ? '연결 등록' : '새 버전 저장', save, row, true, !draft.validationId);
    }

    async function save() {
      const saved = await run(async () => {
        draft.saveKey ??= globalThis.crypto.randomUUID();
        message = status.textContent = '';
        let data;
        try {
          data = await call(draft.action === 'connect' ? '/connect' : '/change',
            { ...payload(), validationId: draft.validationId }, { 'Idempotency-Key': draft.saveKey });
        } catch (failure) {
          if (!disposed && [400, 401, 403, 404, 409, 410, 422].includes(failure.status)) {
            draft.saveKey = draft.validationId = null;
            draft.stale = failure.status === 409;
          }
          throw failure;
        }
        pathId(data.jobId);
        job = { id: data.jobId, status: 'queued' };
        page = 'progress';
        message = '';
        schedulePoll();
      }, '저장 요청을 확인하지 못했습니다. 같은 요청을 다시 시도해 주세요.');
      if (!saved && !disposed && page === 'wizard') render();
    }

    function schedulePoll() {
      timer = setTimeout(poll, pollIntervalMs);
    }

    async function poll() {
      timer = undefined;
      const updated = await run(async () => {
        const data = await call('/job/' + pathId(job.id));
        if (!Object.hasOwn(jobStates, data.status)) throw new Error();
        job = { ...data, id: job.id };
        if (job.status === 'queued' || job.status === 'running') schedulePoll();
      }, '작업 상태를 확인하지 못했습니다. 상태를 다시 확인해 주세요.', false);
      if (!updated && !disposed && page === 'progress') render();
    }

    function renderProgress() {
      node('h3', operations[draft.action]);
      status.textContent = jobStates[job.status];
      if (job.status === 'succeeded' && Array.isArray(job.counts) && job.counts.length) {
        const table = node('table');
        node('caption', '첫 적재 행 수 대조', table);
        const headers = node('tr', undefined, node('thead', undefined, table));
        for (const title of ['테이블', '원천', 'Bronze', 'Silver']) node('th', title, headers).scope = 'col';
        const rows = node('tbody', undefined, table);
        for (const entry of job.counts) {
          if (!entry || typeof entry.schema !== 'string' || typeof entry.table !== 'string'
              || ![entry.source, entry.bronze, entry.silver].every(n => Number.isSafeInteger(n) && n >= 0)) continue;
          const row = node('tr', undefined, rows);
          node('th', entry.schema + '.' + entry.table, row).scope = 'row';
          for (const value of [entry.source, entry.bronze, entry.silver]) node('td', String(value), row);
        }
      }
      if (job.status === 'queued' || job.status === 'running') {
        const progress = node('progress');
        progress.max = 100;
        if (Number.isFinite(job.percent)) progress.value = Math.max(0, Math.min(100, job.percent));
        progress.setAttribute('aria-label', '작업 진행률');
        if (error) button('상태 다시 확인', poll, actions(), true);
      } else {
        const row = actions();
        if (job.status === 'failed') {
          node('p', labelFor(diagnostics, job.code, '설정을 검토한 뒤 새 요청을 제출할 수 있습니다.'));
          button('설정 다시 검토', () => {
            job = null;
            page = 'wizard';
            move(4);
          }, row, true);
        }
        button('목록으로', () => showSources(job.status === 'succeeded' ? '새 버전이 저장되었습니다.' : ''), row);
      }
    }

    render(false);
    const ready = showSources();
    return {
      ready,
      destroy() {
        disposed = true;
        controller.abort();
        clearTimeout(timer);
        source = draft = job = null;
        view.remove();
      },
    };
  }

  const maxCaBytes = 16 * 1024;
  const tlsOptions = [
    ['verify-full', '인증서와 호스트 이름 검증 (verify-full)'],
    ['disable', 'TLS 없음 (허용된 내부 연결 전용)'],
  ];

  function numericAddress(address) {
    if (typeof address !== 'string') return false;
    if (/^(?:\d{1,3}\.){3}\d{1,3}$/.test(address)) {
      return address.split('.').every(part => Number(part) <= 255 && String(Number(part)) === part);
    }
    if (!address.includes(':') || !/^[\da-f:.]+$/i.test(address)) return false;
    try {
      return Boolean(new URL('http://[' + address + ']').hostname);
    } catch {
      return false;
    }
  }

  function mountOwned(container, { tab, destinations, request, onCancel, onConnected }) {
    const allowed = destinations.filter(entry => entry.tab === tab);
    const controller = new AbortController();
    const { signal } = controller;
    const doc = container.ownerDocument;
    const view = doc.createElement('section');
    const headingId = 'source-wizard-' + ++instanceCount + '-heading';
    view.className = 'source-wizard source-wizard--owned';
    view.setAttribute('aria-labelledby', headingId);
    container.append(view);
    let busy = false;
    let clearCredentials = () => {};
    let draft = { name: '', host: '', port: 5432, database: '', tls: 'verify-full' };
    let resolution;
    let message;
    let feedback;
    const { node, button, field, actions, formAction } = controls(doc, () => view,
      form => !busy && !signal.aborted && view.contains(form));

    function destroy() {
      clearCredentials();
      controller.abort();
      resolution = null;
      view.remove();
    }

    function render(title, issue = '') {
      clearCredentials();
      clearCredentials = () => {};
      view.replaceChildren();
      const heading = node('h3', title);
      heading.id = headingId;
      heading.tabIndex = -1;
      heading.focus();
      message = node('p');
      message.className = 'source-wizard__status';
      message.setAttribute('role', 'status');
      feedback = node('p', issue);
      feedback.className = 'source-wizard__error';
      feedback.setAttribute('role', 'alert');
    }

    function cancel(row) {
      button('취소', onCancel, row);
    }

    function setBusy(value, fields, status = '') {
      busy = fields.disabled = value;
      view.setAttribute('aria-busy', String(value));
      message.textContent = status;
    }

    function renderDestination(issue) {
      resolution = null;
      render('PostgreSQL 연결 추가', issue);
      const form = node('form');
      form.method = 'post';
      const fields = node('fieldset', undefined, form);
      const picker = field(fields, '허용된 접속 대상', {
        options: [['', '직접 입력'], ...allowed.map(({ name, host, port, database }, index) =>
          [String(index), `${name} · ${host}:${port}/${database}`])],
        update(value) {
          const destination = allowed[value];
          if (!destination) return;
          for (const [key, input] of Object.entries(inputs)) input.value = String(destination[key]);
        },
      });
      const inputs = {};
      for (const [key, label] of [['name', '연결 이름'], ['host', '호스트'], ['port', '포트'], ['database', '데이터베이스']]) {
        inputs[key] = field(fields, label, {
          value: String(draft[key]), type: key === 'port' ? 'number' : 'text', required: true,
          update: () => { picker.value = ''; },
        });
      }
      inputs.port.min = '1';
      inputs.port.max = '65535';
      inputs.port.step = '1';
      const tabField = field(fields, '탭', {
        options: [[tab, tab === 'mart' ? '데이터 마트 DB' : '운영 DB']], value: tab,
      });
      tabField.disabled = true;
      inputs.tls = field(fields, 'TLS', {
        options: tlsOptions.filter(([mode]) => mode === 'verify-full' || allowed.some(entry => entry.tls === mode)),
        value: draft.tls, update: () => { picker.value = ''; },
      });
      formAction(form, '접속 주소 확인', async () => {
        draft = {
          name: inputs.name.value.trim(), host: inputs.host.value,
          port: Number(inputs.port.value), database: inputs.database.value, tls: inputs.tls.value,
        };
        const destination = allowed.find(entry => ['host', 'port', 'database', 'tls']
          .every(key => entry[key] === draft[key]));
        if (!draft.name || !Number.isInteger(draft.port) || !destination) {
          feedback.textContent = '연결 이름을 입력하고 허용된 호스트, 포트, 데이터베이스 및 TLS 설정을 확인해 주세요.';
          return;
        }
        feedback.textContent = '';
        setBusy(true, fields, '접속 주소를 확인하는 중입니다.');
        try {
          const engine = destination.engine === 'postgresql' ? 'postgresql' : 'postgres';
          const reply = await request('/api/explorer/resolve', signal, { ...draft, engine, tab });
          if (signal.aborted) return;
          if (typeof reply?.resolutionId !== 'string' || !reply.resolutionId || !numericAddress(reply.address)) {
            throw new Error();
          }
          resolution = { resolutionId: reply.resolutionId, address: reply.address };
          renderPin();
        } catch (error) {
          if (!signal.aborted) feedback.textContent = ownedError(error, '접속 주소를 확인할 수 없습니다.');
        } finally {
          if (!signal.aborted) setBusy(false, fields);
        }
      }, fields);
      cancel(actions(form));
    }

    function renderPin() {
      render('접속 주소 확인');
      node('p', `${draft.host}:${draft.port} / ${draft.database}`);
      const pin = node('p', `확정할 IP 주소 ${resolution.address}`);
      pin.className = 'source-wizard__pin';
      if (draft.tls === 'disable') node('p', 'TLS가 꺼져 있어 계정 정보와 데이터가 암호화되지 않습니다.');
      const row = actions();
      button('이 주소로 계속', () => {
        if (!signal.aborted && resolution && view.contains(pin)) renderCredentials();
      }, row, true);
      button('이전', () => renderDestination(), row);
      cancel(row);
    }

    function renderCredentials() {
      render('읽기 전용 계정 입력');
      node('p', `${draft.host} · ${resolution.address}`);
      const form = node('form');
      form.method = 'post';
      form.noValidate = true;
      const fields = node('fieldset', undefined, form);
      const username = field(fields, '사용자 이름', { required: true });
      username.autocomplete = 'off';
      username.maxLength = 256;
      const password = field(fields, '비밀번호', { type: 'password', required: true });
      password.autocomplete = 'off';
      password.maxLength = 1024;
      let caFile;
      const caMode = draft.tls === 'verify-full' ? field(fields, '인증 기관', {
        options: [['public', '공개 CA'], ['private', '사설 CA (PEM 파일)']], value: 'public',
        update(value) {
          const useFile = value === 'private';
          caFile.value = '';
          caFile.parentNode.hidden = caFile.disabled = !useFile;
          caFile.required = useFile;
        },
      }) : null;
      if (caMode) {
        caFile = field(fields, 'CA 인증서 (PEM, 최대 16 KiB)', { type: 'file' });
        caFile.accept = '.pem,.crt';
        caFile.parentNode.hidden = caFile.disabled = true;
      }
      clearCredentials = () => {
        username.value = password.value = '';
        if (caFile) caFile.value = '';
      };
      formAction(form, '연결 등록', async () => {
        if (!resolution || !username.value.trim() || username.value.length > username.maxLength
            || !password.value || password.value.length > password.maxLength) {
          clearCredentials();
          feedback.textContent = '읽기 전용 사용자 이름과 비밀번호를 입력해 주세요.';
          return;
        }
        const file = caMode?.value === 'private' ? caFile.files?.[0] : null;
        let payload = { resolutionId: resolution.resolutionId, username: username.value, password: password.value, caPem: null };
        const discard = () => { payload = null; };
        signal.addEventListener('abort', discard, { once: true });
        clearCredentials();
        feedback.textContent = '';
        setBusy(true, fields, 'DB에 연결하는 중입니다.');
        try {
          if (caMode?.value === 'private') {
            if (!file || file.size < 1 || file.size > maxCaBytes) {
              feedback.textContent = '16 KiB 이하의 PEM CA 인증서 파일을 선택해 주세요.';
              return;
            }
            const pem = (await file.text()).trim();
            if (signal.aborted) return;
            if (pem.length > maxCaBytes || !pem.trim()
                || pem.replace(/-----BEGIN CERTIFICATE-----[\s\dA-Za-z+/=]+-----END CERTIFICATE-----/g, '').trim()) {
              feedback.textContent = 'PEM 형식의 CA 인증서 파일을 선택해 주세요.';
              return;
            }
            payload.caPem = pem;
          }
          let pending;
          try {
            pending = request('/api/explorer/register', signal, payload);
          } finally {
            payload = null;
          }
          const reply = await pending;
          if (signal.aborted) return;
          if (reply?.status !== 'connected' || typeof reply.id !== 'string' || !reply.id) throw new Error();
          onConnected(reply);
        } catch (error) {
          if (!signal.aborted) renderDestination(ownedError(error, '연결을 등록할 수 없습니다. 접속 주소를 다시 확인해 주세요.'));
        } finally {
          payload = null;
          signal.removeEventListener('abort', discard);
          if (!signal.aborted) setBusy(false, fields);
        }
      }, fields);
      const row = actions(form);
      button('이전', () => { if (!busy) renderPin(); }, row);
      cancel(row);
    }

    renderDestination();
    return { destroy };
  }

  function ownedError(error, fallback) {
    return labelFor({
      ...diagnostics,
      invalid_request: '입력한 연결 설정을 확인해 주세요.',
      destination_denied: '허용된 접속 대상과 설정을 확인해 주세요.',
      dns_failed: '호스트의 IP 주소를 확인할 수 없습니다.',
      connection_busy: '다른 연결 요청이 처리 중입니다. 잠시 후 다시 시도해 주세요.',
      connection_limit: '저장할 수 있는 연결 수를 초과했습니다.',
      resolution_expired: '주소 확인이 만료되었습니다. 접속 주소를 다시 확인해 주세요.',
      invalid_ca: 'PEM CA 인증서를 확인해 주세요.',
    }, error?.code, fallback);
  }

  const exported = { mount, mountOwned };
  if (typeof module === 'object' && module.exports) module.exports = exported;
  else root.DBExplorerSourceWizard = exported;
})(typeof globalThis === 'object' ? globalThis : this);
