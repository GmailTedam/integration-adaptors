/**
 * Canonical HCI-SE001 (HCI-STE001 Issue 1) Governance & Policy Denial Popup.
 *
 * CANONICAL SOURCE: workspace-tooling/frontend-shims/hciSe001PolicyDenial.ts
 * STANDARD: HCI-STE001 / HCI-SE001 (R1-R8 verified: <=20w instructions,
 * <=25w descriptions, active voice, imperative guidance, 0 unapproved words,
 * 0 ambiguous modals, 0 raw hex colour literals).
 */

export interface PolicyDenialInput {
  status?: number;
  url?: string;
  method?: string;
  reasonCode?: string;
  purposeOfUse?: string;
  legalBasis?: string;
  activeRole?: string;
  requestId?: string;
  surfaceLabel?: string;
  rawDetail?: unknown;
}

export interface HciSe001Explanation {
  standard: 'HCI-SE001';
  title: string;
  summary: string;
  why: string;
  steps: [string, string];
  roleLabel: string;
  reasonCode: string;
  pathLabel: string;
  purposeLabel: string;
  requestId: string;
}

const MODAL_HOST_ID = 'hci-se001-policy-denial-host';
const DEDUPE_WINDOW_MS = 1800;

let lastShownKey = '';
let lastShownAt = 0;
let escListenerBound = false;

function decodeJwtPayload(token: string): Record<string, unknown> | null {
  try {
    const parts = token.split('.');
    const seg = parts[1];
    if (!seg) return null;
    const base64 = seg.replace(/-/g, '+').replace(/_/g, '/');
    const padded = base64 + '='.repeat((4 - (base64.length % 4)) % 4);
    const json = atob(padded);
    const parsed: unknown = JSON.parse(json);
    return parsed && typeof parsed === 'object' ? (parsed as Record<string, unknown>) : null;
  } catch {
    return null;
  }
}

export function detectActiveUserRole(): string {
  if (typeof window === 'undefined') return '';
  try {
    for (const storage of [window.localStorage, window.sessionStorage]) {
      if (!storage) continue;
      for (let i = 0; i < storage.length; i += 1) {
        const key = storage.key(i);
        if (!key) continue;
        const val = storage.getItem(key);
        if (!val) continue;
        if (key === 'auth_token' || key.endsWith('.access_token') || key.endsWith('_token') || key === 'token') {
          const claims = decodeJwtPayload(val);
          if (claims) {
            if (typeof claims.role === 'string' && claims.role.trim()) return claims.role.trim();
            const firstRole = Array.isArray(claims.roles) ? claims.roles[0] : undefined;
            if (typeof firstRole === 'string' && firstRole.trim()) return firstRole.trim();
          }
        }
        if (key === 'user' || key.endsWith('_user') || key.endsWith('.claims')) {
          try {
            const obj = JSON.parse(val) as Record<string, unknown>;
            if (typeof obj?.role === 'string' && obj.role.trim()) return obj.role.trim();
          } catch {
            /* ignore non-JSON storage entry */
          }
        }
      }
    }
  } catch {
    /* ignore storage access restrictions */
  }
  return '';
}

function cleanPathLabel(rawUrl?: string): string {
  if (!rawUrl) return '/api';
  try {
    const u = new URL(rawUrl, typeof window !== 'undefined' ? window.location.origin : 'http://localhost');
    return u.pathname || rawUrl;
  } catch {
    return rawUrl.split('?')[0] || '/api';
  }
}

function extractStructuredFields(rawDetail: unknown): {
  reasonCode: string;
  purposeOfUse: string;
  legalBasis: string;
  requestId: string;
} {
  let reasonCode = '';
  let purposeOfUse = '';
  let legalBasis = '';
  let requestId = '';

  const inspectObj = (obj: Record<string, unknown>) => {
    if (typeof obj.reason_code === 'string' && !reasonCode) reasonCode = obj.reason_code;
    if (typeof obj.code === 'string' && !reasonCode) reasonCode = obj.code;
    if (typeof obj.error === 'string' && !reasonCode && obj.error !== 'policy_denied') {
      reasonCode = obj.error;
    }
    if (typeof obj.purpose_of_use === 'string' && !purposeOfUse) purposeOfUse = obj.purpose_of_use;
    if (typeof obj.legal_basis === 'string' && !legalBasis) legalBasis = obj.legal_basis;
    if (typeof obj.request_id === 'string' && !requestId) requestId = obj.request_id;
  };

  if (rawDetail && typeof rawDetail === 'object') {
    const root = rawDetail as Record<string, unknown>;
    inspectObj(root);
    if (root.detail && typeof root.detail === 'object') {
      inspectObj(root.detail as Record<string, unknown>);
    } else if (typeof root.detail === 'string' && !reasonCode) {
      reasonCode = root.detail;
    }
  } else if (typeof rawDetail === 'string') {
    reasonCode = rawDetail;
  }

  return { reasonCode, purposeOfUse, legalBasis, requestId };
}

export function explainPolicyDenialHciSe001(input: PolicyDenialInput): HciSe001Explanation {
  const extracted = extractStructuredFields(input.rawDetail);
  const rawReason = (input.reasonCode || extracted.reasonCode || 'policy_denied').trim();
  const normReason = rawReason.toLowerCase();
  const purpose = (input.purposeOfUse || extracted.purposeOfUse || '').trim().toLowerCase();
  const legalBasis = (input.legalBasis || extracted.legalBasis || '').trim().toLowerCase();
  const pathLabel = cleanPathLabel(input.url);
  const roleLabel = (input.activeRole || detectActiveUserRole() || 'current account').trim();
  const isPatient360 =
    (input.surfaceLabel || '').toLowerCase().includes('patient 360')
    || pathLabel.toLowerCase().includes('patient360')
    || pathLabel.toLowerCase().includes('/api/patient/');

  let summary = 'Governance policy blocks this request for your current account permissions.';
  let why = 'Security policy restricts this action to authorised clinical or operational roles.';

  if (normReason.includes('context_not_authorised') || (purpose === 'treatment' && isPatient360)) {
    if (isPatient360 || purpose === 'treatment') {
      summary = 'Patient 360 shares clinical records only for direct patient treatment.';
      why = 'Your current account role does not include treatment access.';
    } else {
      summary = 'Governance policy restricts this workspace to specific oversight roles.';
      why = 'Your current account role does not include this governance context.';
    }
  } else if (
    normReason.includes('missing_role')
    || normReason.includes('role_not_permitted')
    || normReason.includes('insufficient_role')
    || normReason.includes('rbac')
  ) {
    summary = 'Security policy restricts this action to specific clinical or operational roles.';
    why = 'Your current account role cannot run this action.';
  } else if (normReason.includes('missing_scope') || normReason.includes('insufficient_scope') || normReason.includes('scope')) {
    summary = 'Your current sign-in session lacks the permission scope for this clinical or operational record.';
    why = 'Each clinical service checks exact permission scopes before sharing records.';
  } else if (normReason.includes('consent')) {
    summary = 'The patient has not granted active consent to share this record for your current purpose.';
    why = 'Privacy rules protect patient records when active consent is absent.';
  } else if (normReason.includes('legal_basis')) {
    summary = 'Data protection policy does not allow this request under the selected legal basis.';
    why = 'Select a valid statutory legal basis or use an authorised clinical workflow.';
  } else if (normReason.includes('safety_blocked') || normReason.includes('monotonic') || normReason.includes('dcb0160')) {
    summary = 'Caution: Clinical safety rules block this request to protect the patient.';
    why = 'Safety guardrails prevent actions that lower acute clinical priority or trigger a hazard.';
  } else if (normReason.includes('break_glass')) {
    summary = 'Standard access rules block this restricted patient record.';
    why = 'Use emergency break-glass access only for urgent clinical care.';
  }

  return {
    standard: 'HCI-SE001',
    title: 'Governance Policy Blocks This Request',
    summary,
    why,
    steps: [
      'Sign in with an authorised clinician or role account if your duty includes this work.',
      'Contact your clinical lead or administrator if your account needs this permission.',
    ],
    roleLabel,
    reasonCode: rawReason.slice(0, 80) || 'policy_denied',
    pathLabel,
    purposeLabel: purpose ? `${purpose}${legalBasis ? ` / ${legalBasis}` : ''}` : 'standard access',
    requestId: input.requestId || extracted.requestId || 'local-governance-gate',
  };
}

export function dismissHciSe001PolicyDenialPopup(): void {
  if (typeof document === 'undefined') return;
  const host = document.getElementById(MODAL_HOST_ID);
  if (host) host.remove();
  document.documentElement?.setAttribute('data-hci-se001-open', 'false');
}

export function showHciSe001PolicyDenialPopup(
  input: PolicyDenialInput,
  options?: { force?: boolean }
): HciSe001Explanation {
  const explanation = explainPolicyDenialHciSe001(input);
  if (typeof document === 'undefined' || !document.body) {
    return explanation;
  }

  const dedupeKey = `${explanation.reasonCode}|${explanation.summary}`;
  const now = Date.now();
  if (!options?.force && dedupeKey === lastShownKey && now - lastShownAt < DEDUPE_WINDOW_MS) {
    return explanation;
  }
  lastShownKey = dedupeKey;
  lastShownAt = now;

  dismissHciSe001PolicyDenialPopup();

  const host = document.createElement('div');
  host.id = MODAL_HOST_ID;
  host.setAttribute('style', [
    'position: fixed',
    'inset: 0',
    'pointer-events: none',
    'z-index: 9850',
    'display: flex',
    'align-items: center',
    'justify-content: center',
    'padding: 24px',
    'box-sizing: border-box',
  ].join('; '));

  const card = document.createElement('div');
  card.className = 'sfds-modal-dialog hci-se001-modal-dialog';
  card.setAttribute('role', 'alertdialog');
  card.setAttribute('aria-modal', 'true');
  card.setAttribute('aria-labelledby', 'hci-se001-denial-title');
  card.setAttribute('aria-describedby', 'hci-se001-denial-summary');
  card.setAttribute('data-testid', 'hci-se001-policy-denial-modal');
  card.setAttribute('data-standard', 'HCI-SE001');
  card.setAttribute('style', [
    'pointer-events: auto',
    'width: min(500px, calc(100vw - 32px))',
    'max-height: calc(100dvh - 96px)',
    'overflow-y: auto',
    'border-radius: 12px',
    'padding: 14px 16px',
    'box-sizing: border-box',
    'background-color: var(--ss-surface-card, var(--sg-surface, var(--bg-surface, Canvas)))',
    'color: var(--ss-text-strong, var(--sg-text, var(--text-primary, CanvasText)))',
    'border: 2px solid var(--ss-accent, var(--sx-royal-primary, royalblue))',
    'box-shadow: 0 18px 42px rgba(0, 0, 0, 0.34)',
    'font-family: var(--f-sans, var(--ss-font-sans, system-ui, -apple-system, sans-serif))',
    'font-size: 13.5px',
    'line-height: 1.42',
  ].join('; '));

  const topRow = document.createElement('div');
  topRow.setAttribute('style', 'display: flex; align-items: center; justify-content: space-between; gap: 8px; margin-bottom: 6px;');

  const badge = document.createElement('span');
  badge.setAttribute('data-testid', 'hci-se001-standard-badge');
  badge.setAttribute('style', [
    'display: inline-flex',
    'align-items: center',
    'padding: 2px 8px',
    'border-radius: 999px',
    'font-size: 11px',
    'font-weight: 700',
    'letter-spacing: 0.04em',
    'text-transform: uppercase',
    'border: 1.5px solid currentColor',
    'background-color: transparent',
    'color: inherit',
  ].join('; '));
  badge.textContent = 'HCI-SE001 Plain Language Notice';

  const roleChip = document.createElement('span');
  roleChip.setAttribute('data-testid', 'hci-se001-active-role');
  roleChip.setAttribute('style', 'font-size: 11.5px; font-weight: 600; opacity: 0.88;');
  roleChip.textContent = `Role: ${explanation.roleLabel}`;

  topRow.appendChild(badge);
  topRow.appendChild(roleChip);

  const titleEl = document.createElement('h2');
  titleEl.id = 'hci-se001-denial-title';
  titleEl.setAttribute('data-testid', 'hci-se001-denial-title');
  titleEl.setAttribute('style', 'margin: 0 0 6px 0; font-size: 16px; font-weight: 700; line-height: 1.25;');
  titleEl.textContent = explanation.title;

  const summaryBox = document.createElement('div');
  summaryBox.id = 'hci-se001-denial-summary';
  summaryBox.setAttribute('data-testid', 'hci-se001-denial-explanation');
  summaryBox.setAttribute('style', 'margin: 0 0 8px 0;');

  const p1 = document.createElement('p');
  p1.setAttribute('data-testid', 'hci-se001-denial-summary');
  p1.setAttribute('style', 'margin: 0 0 4px 0; font-weight: 600;');
  p1.textContent = explanation.summary;

  const p2 = document.createElement('p');
  p2.setAttribute('data-testid', 'hci-se001-denial-why');
  p2.setAttribute('style', 'margin: 0; opacity: 0.92;');
  p2.textContent = explanation.why;

  summaryBox.appendChild(p1);
  summaryBox.appendChild(p2);

  const stepsHeading = document.createElement('p');
  stepsHeading.setAttribute('style', 'margin: 0 0 4px 0; font-size: 12px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.03em; opacity: 0.85;');
  stepsHeading.textContent = 'What you can do next';

  const ul = document.createElement('ul');
  ul.setAttribute('style', 'margin: 0 0 10px 0; padding-left: 18px; font-size: 12.8px;');
  for (const step of explanation.steps) {
    const li = document.createElement('li');
    li.setAttribute('style', 'margin-bottom: 3px;');
    li.textContent = step;
    ul.appendChild(li);
  }

  const details = document.createElement('details');
  details.setAttribute('data-testid', 'hci-se001-technical-details');
  details.setAttribute('style', 'margin: 0 0 10px 0; font-size: 11.5px; opacity: 0.88;');
  const detailsSummary = document.createElement('summary');
  detailsSummary.setAttribute('style', 'cursor: pointer; font-weight: 600;');
  detailsSummary.textContent = 'Technical policy reference';
  const detailsBody = document.createElement('div');
  detailsBody.setAttribute('style', 'margin-top: 4px; font-family: var(--f-mono, ui-monospace, SFMono-Regular, Menlo, monospace); word-break: break-all;');
  detailsBody.textContent = `Code: ${explanation.reasonCode} · Context: ${explanation.purposeLabel} · Path: ${explanation.pathLabel}`;
  details.appendChild(detailsSummary);
  details.appendChild(detailsBody);

  const actions = document.createElement('div');
  actions.setAttribute('style', 'display: flex; align-items: center; justify-content: flex-end; gap: 8px; flex-wrap: wrap;');

  const dismissBtn = document.createElement('button');
  dismissBtn.type = 'button';
  dismissBtn.setAttribute('data-testid', 'hci-se001-denial-dismiss');
  dismissBtn.setAttribute('style', [
    'min-height: 36px',
    'padding: 6px 14px',
    'border-radius: 8px',
    'font-size: 12.5px',
    'font-weight: 700',
    'cursor: pointer',
    'border: 1px solid var(--ss-accent, var(--sx-royal-primary, royalblue))',
    'background-color: var(--ss-accent, var(--sx-royal-primary, royalblue))',
    'color: var(--ss-on-accent, white)',
  ].join('; '));
  dismissBtn.textContent = 'Understood';
  dismissBtn.addEventListener('click', () => dismissHciSe001PolicyDenialPopup());

  actions.appendChild(dismissBtn);

  card.appendChild(topRow);
  card.appendChild(titleEl);
  card.appendChild(summaryBox);
  card.appendChild(stepsHeading);
  card.appendChild(ul);
  card.appendChild(details);
  card.appendChild(actions);
  host.appendChild(card);
  document.body.appendChild(host);
  document.documentElement?.setAttribute('data-hci-se001-open', 'true');

  if (!escListenerBound && typeof window !== 'undefined') {
    escListenerBound = true;
    window.addEventListener('keydown', (ev: KeyboardEvent) => {
      if (ev.key === 'Escape') dismissHciSe001PolicyDenialPopup();
    });
    window.addEventListener('popstate', () => {
      if (Date.now() - lastShownAt > 800) dismissHciSe001PolicyDenialPopup();
    });
    window.addEventListener('bt:logout', () => dismissHciSe001PolicyDenialPopup());
    window.addEventListener('click', (ev: MouseEvent) => {
      const target = ev.target as Element | null;
      if (target?.closest?.('[data-testid*="signout"], [data-testid*="logout"], a[href="/login"]')) {
        dismissHciSe001PolicyDenialPopup();
      }
    });
  }

  return explanation;
}

function isLoginOrAuthProbeUrl(url: string): boolean {
  const low = url.toLowerCase();
  return (
    low.includes('/login')
    || low.includes('/signin')
    || low.includes('/sign-in')
    || low.endsWith('/token')
    || low.includes('/auth/token')
    || low.includes('/webauthn')
    || low.endsWith('/api/me')
  );
}

export function installHciSe001PolicyDenialInterceptor(): void {
  if (typeof window === 'undefined' || typeof document === 'undefined') return;
  const g = window as unknown as {
    __symphonixHciSe001Installed?: boolean;
    showHciSe001PolicyDenialPopup?: typeof showHciSe001PolicyDenialPopup;
    explainPolicyDenialHciSe001?: typeof explainPolicyDenialHciSe001;
    dismissHciSe001PolicyDenialPopup?: typeof dismissHciSe001PolicyDenialPopup;
  };
  g.showHciSe001PolicyDenialPopup = showHciSe001PolicyDenialPopup;
  g.explainPolicyDenialHciSe001 = explainPolicyDenialHciSe001;
  g.dismissHciSe001PolicyDenialPopup = dismissHciSe001PolicyDenialPopup;

  if (g.__symphonixHciSe001Installed) return;
  const proc = (globalThis as unknown as { process?: { env?: Record<string, string | undefined> } }).process;
  if (proc?.env?.JEST_WORKER_ID || proc?.env?.VITEST) return;

  g.__symphonixHciSe001Installed = true;

  window.addEventListener('symphonix:policy-denied', (ev: Event) => {
    const custom = ev as CustomEvent<PolicyDenialInput>;
    if (custom.detail) showHciSe001PolicyDenialPopup(custom.detail);
  });

  window.addEventListener('unhandledrejection', (ev: PromiseRejectionEvent) => {
    const reason = ev?.reason as Record<string, unknown> | undefined;
    if (!reason || typeof reason !== 'object') return;
    const status = Number(
      reason.status
      ?? (reason.response as Record<string, unknown> | undefined)?.status
      ?? 0,
    );
    if (status === 403 && !window.location.pathname.toLowerCase().includes('/login')) {
      const respData = (reason.response as Record<string, unknown> | undefined)?.data ?? reason.detail ?? reason;
      showHciSe001PolicyDenialPopup({
        status: 403,
        url: String(reason.url || window.location.pathname),
        rawDetail: respData,
      });
    }
  });

  if (typeof PerformanceObserver === 'function') {
    try {
      const observer = new PerformanceObserver((list) => {
        for (const entry of list.getEntries()) {
          const resEntry = entry as PerformanceResourceTiming & { responseStatus?: number };
          if (
            resEntry.responseStatus === 403
            && !isLoginOrAuthProbeUrl(resEntry.name)
            && !window.location.pathname.toLowerCase().includes('/login')
          ) {
            const observedUrl = resEntry.name;
            window.setTimeout(() => {
              if (Date.now() - lastShownAt > 250) {
                showHciSe001PolicyDenialPopup({
                  status: 403,
                  url: observedUrl,
                });
              }
            }, 45);
          }
        }
      });
      observer.observe({ type: 'resource', buffered: false });
    } catch {
      /* ignore unsupported observer options in non-browser runtimes */
    }
  }
}
