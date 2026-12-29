// ── State ──────────────────────────────────────────────────────────────────
const DASH_PARAMS     = new URLSearchParams(window.location.search);
const DASH_KEY        = DASH_PARAMS.get('key') || '';
const INITIAL_SENDER_ID = DASH_PARAMS.get('sender_id') || '';
let initialSenderOpened = false;
let currentSenderId   = null;
const composerDrafts = new Map();
let composerRevision = 0;
let helperDraftRevision = 0;
let aiPendingSource = null;
function rememberComposerDraft() {
  if (currentSenderId) composerDrafts.set(currentSenderId,document.getElementById('messageInput')?.value || '');
}
document.addEventListener('input',event=>{
  if (event.target?.id==='messageInput') { composerRevision++; rememberComposerDraft(); }
  if (event.target?.id==='hiUnifiedText') helperDraftRevision++;
});
let currentCustomer   = null;
let currentAdContext  = null;
let allConversations  = [];
let currentFilter     = 'all';
let currentStoreFilter = DASH_PARAMS.get('store_id') || 'all';
let inboxRequest = null;
let inboxSearchTimer;
let searchQuery       = '';
let convLimit = 20;
let convOffset = 0;
let isLoadingMoreConv = false;
let hasMoreConv = true;
let inboxLoadError = '';
let inboxRetryOptions = null;
let inboxLoadedQuery = '';
let inboxMutationRevision = 0;
const reviewCloseRequests = new Map();
let pollConvTimer     = null;
let statsPollTimer    = null;
let statsRequest      = null;
let pollMsgTimer      = null;
let messageRequest = null;
const messageCache = new Map();
let renderedMessageSender = null;
let composerImages = [];
let composerSendIdentity = null;
let imageUploadGeneration = 0;
let aiPendingReply    = null;
let allProducts       = [];
let productRequestVersion = 0;
let globalAIEnabled   = true;
const storeAIStates = new Map();
const storePlatformAIStates = new Map();
let storeAICatalog = [];
let storeAIRevision = 0;
const storeAIWriteVersions = new Map();
const storeAIPending = new Set();
const storePlatformAIPending = new Set();
const BARAAH_STORE_ID = 'baraah-kids';
const BARAAH_PLATFORM_CONTROLS = [
  { key: 'all', label: 'كل الحسابات', icon: 'bi-layers' },
  { key: 'facebook', label: 'فيسبوك', icon: 'bi-facebook' },
  { key: 'instagram', label: 'إنستغرام', icon: 'bi-instagram' },
  { key: 'tiktok', label: 'تيك توك', icon: 'bi-tiktok' },
];
let currentConversationAIEnabled = true;
const conversationAIWritePending = new Set();
const conversationAIWriteVersions = new Map();
let audioUnlocked     = false;
const messageSound    = new Audio('/aud/cheerful-527.mp3');
const reviewSound     = new Audio('/aud/young-rooster-cock-a-doodle-doo.mp3');
const imageSound      = new Audio('/aud/young-rooster-cock-a-doodle-doo.mp3');
const latestIncomingBySender = {};
const pendingReviewsBySender = {};
const openProblemsBySender = {};
const latestConversationTimeBySender = {};
const latestImageIdBySender = {};

messageSound.preload = 'auto';
reviewSound.preload  = 'auto';
imageSound.preload   = 'auto';
imageSound.loop      = false;

// ── Auth Fetch ─────────────────────────────────────────────────────────────
function apiFetch(url, opts = {}) {
  opts.headers = { ...(opts.headers || {}), 'X-Dashboard-Key': DASH_KEY };
  if (!opts.method || opts.method.toUpperCase() === 'GET') {
    const sep = url.includes('?') ? '&' : '?';
    url = `${url}${sep}_t=${Date.now()}`;
  }
  return fetch(url, opts);
}

// ── Boot ───────────────────────────────────────────────────────────────────
document.addEventListener('DOMContentLoaded', () => {
  document.addEventListener('click', unlockAudioOnce, { once: true });
  const messagesArea = document.getElementById('messagesArea');
  for (const type of ['wheel', 'touchmove']) messagesArea.addEventListener(type, () => { messagesArea.dataset.followLatest = '0'; }, {passive:true});
  const custEl = document.getElementById('customerList');
  if (custEl) custEl.addEventListener('scroll', onCustomerListScroll);
  syncConversationFilterUI();
  loadInboxStores();
  setInterval(() => { if (!document.hidden) refreshStoreAIStates(false); }, 15000);
  loadConversations();
  loadStats();
  loadProducts();
  statsPollTimer = setInterval(() => { if (!document.hidden) loadStats(); }, 30000);
  pollConvTimer = setInterval(() => {
    if (document.hidden || inboxRequest) return;
    loadConversations(false);
  }, 12000);
  if (INITIAL_SENDER_ID && window.innerWidth <= 768) {
    history.replaceState({...(history.state || {}), dashboardConversation: INITIAL_SENDER_ID}, '', location.href);
  }
});

window.addEventListener('popstate', () => {
  if (window.innerWidth > 768) return;
  const historySender = history.state?.dashboardConversation || '';
  if (historySender && historySender !== currentSenderId) selectConversation(historySender);
  else if (currentSenderId && !historySender) closeMobileConversation(true);
});

// ══ PWA Install ═══════════════════════════════════════════════════════════
function installPWA() { window.soofPWA?.open(true); }

// ══ Mobile Panels ══════════════════════════════════════════════════════════
function toggleSidebar() {
  if (window.innerWidth <= 768) { toggleDashboardDrawer(); return; }
  const sb = document.getElementById('sidebarPanel');
  const ov = document.getElementById('mobileOverlay');
  const cp = document.getElementById('controlPanel');
  const drawer = document.getElementById('dashboardDrawer');
  cp.classList.remove('open');
  drawer?.classList.remove('open');
  sb.classList.toggle('open');
  ov.classList.toggle('show', sb.classList.contains('open'));
}

function toggleControl() {
  const desktop = document.getElementById('desktopCustomerTools');
  if (desktop && !desktop.hidden) { closeDashboardDrawer(); desktop.scrollTop = 0; document.getElementById('controlPanel')?.focus({preventScroll:true}); return; }
  const dialog = document.getElementById('customerToolsDialog');
  if (dialog) { closeDashboardDrawer(); dialog.showModal(); return; }
  const cp = document.getElementById('controlPanel');
  const ov = document.getElementById('mobileOverlay');
  const sb = document.getElementById('sidebarPanel');
  const drawer = document.getElementById('dashboardDrawer');
  sb.classList.remove('open');
  drawer?.classList.remove('open');
  if (window.innerWidth > 992) {
    ov.classList.remove('show');
    cp.focus({ preventScroll: true });
    return;
  }
  cp.classList.toggle('open');
  ov.classList.toggle('show', cp.classList.contains('open'));
}

function toggleDashboardDrawer() {
  const drawer = document.getElementById('dashboardDrawer');
  const ov = document.getElementById('mobileOverlay');
  const sb = document.getElementById('sidebarPanel');
  const cp = document.getElementById('controlPanel');
  sb?.classList.remove('open');
  cp?.classList.remove('open');
  drawer?.classList.toggle('open');
  ov?.classList.toggle('show', drawer?.classList.contains('open'));
}

function closeDashboardDrawer() {
  document.getElementById('dashboardDrawer')?.classList.remove('open');
  const sbOpen = document.getElementById('sidebarPanel')?.classList.contains('open');
  const cpOpen = document.getElementById('controlPanel')?.classList.contains('open');
  document.getElementById('mobileOverlay')?.classList.toggle('show', Boolean(sbOpen || cpOpen));
}

function closeAllPanels() {
  document.getElementById('sidebarPanel').classList.remove('open');
  document.getElementById('controlPanel').classList.remove('open');
  document.getElementById('dashboardDrawer')?.classList.remove('open');
  document.getElementById('mobileOverlay').classList.remove('show');
}

// ══ Conversations ══════════════════════════════════════════════════════════
async function loadConversations(showSpinner = true, isLoadMore = false, resetList = false) {
  // Background refreshes must not cancel a page the operator is loading.
  if (inboxRequest && !showSpinner && !resetList) return;
  inboxRequest?.abort();
  const controller = new AbortController();
  const requestRevision = inboxMutationRevision;
  let retryChangedQuery = false;
  inboxRequest = controller;
  isLoadingMoreConv = isLoadMore;
  inboxLoadError = '';
  inboxRetryOptions = null;
  const listElement = document.getElementById('customerList');
  listElement.setAttribute('aria-busy', 'true');
  listElement.classList.toggle('is-filtering', Boolean(resetList && allConversations.length));
  listElement.inert = Boolean(resetList);
  updateInboxPagination();
  try {
    const sort = document.getElementById('filterSort')?.value || 'latest';
    const latestSort = sort === 'latest';
    const params = inboxQuery();
    const queryKey = params.toString();
    const queryChanged = queryKey !== inboxLoadedQuery;
    const previousHasMore = hasMoreConv;
    const refreshLoaded = !isLoadMore && !showSpinner && !resetList && !queryChanged && allConversations.length;
    // The API caps pages at 100. Refresh that prefix and retain its cached tail.
    const fetchLimit = refreshLoaded ? Math.min(100, Math.max(convLimit, allConversations.length)) : convLimit;
    const fetchOffset = isLoadMore && !latestSort ? allConversations.length : 0;
    
    const previousPending = new Map(allConversations.map(c => [c.sender_id, c.pending_reviews_count || 0]));
    const previousProblems = new Map(allConversations.map(c => [c.sender_id, c.problem_count || 0]));
    params.set("limit", fetchLimit);
    params.set("offset", fetchOffset);
    if (isLoadMore && latestSort && allConversations.length) {
      const last = allConversations[allConversations.length - 1];
      params.set('cursor_time', last.last_time || '');
      params.set('cursor_sender', last.sender_id);
    }
    const res = await apiFetch(`/api/conversations?${params}`, {signal: controller.signal});
    if (!res.ok) throw new Error("فشل تحميل المحادثات");
    const data = await res.json();
    if (inboxRequest !== controller || controller.signal.aborted) return;
    if (requestRevision !== inboxMutationRevision) {
      retryChangedQuery = queryKey !== inboxLoadedQuery;
      return; // A response started before a completed action must not restore old badges.
    }
    inboxLoadedQuery = queryKey;
    
    if (isLoadMore) {
      const newConvs = data.conversations || [];
      const existingIds = new Set(allConversations.map(c => c.sender_id));
      for (const nc of newConvs) {
         if (!existingIds.has(nc.sender_id)) { allConversations.push(nc); existingIds.add(nc.sender_id); }
      }
      convOffset = allConversations.length;
      hasMoreConv = Boolean(data.has_more);
    } else {
      const fresh = data.conversations || [];
      if (refreshLoaded && fresh.length && data.has_more) {
        const seen = new Set(fresh.map(c => c.sender_id));
        const boundary = fresh[fresh.length - 1];
        const tail = allConversations.filter(c => !seen.has(c.sender_id) && compareInboxRows(c, boundary, sort) > 0);
        allConversations = fresh.concat(tail);
        hasMoreConv = tail.length ? previousHasMore : Boolean(data.has_more);
      } else {
        allConversations = fresh;
        hasMoreConv = Boolean(data.has_more);
      }
    }
    convOffset = allConversations.length;
    document.getElementById("inboxConnection").textContent = "محدّث الآن";
    document.getElementById('inboxConnection').dataset.state = 'online';
    setText("topbarConnection", "متصل الآن");
    if (!showSpinner && !isLoadMore) {
      for (const c of allConversations) {
        const prev = previousPending.get(c.sender_id) || pendingReviewsBySender[c.sender_id] || 0;
        const next = c.pending_reviews_count || 0;
        const prevProblems = previousProblems.get(c.sender_id) || openProblemsBySender[c.sender_id] || 0;
        const nextProblems = c.problem_count || 0;
        const previousTime = latestConversationTimeBySender[c.sender_id] || '';
        const nextTime = c.last_time || '';
        const prevImageId = latestImageIdBySender[c.sender_id] || 0;
        const nextImageId = Number(c.last_image_id || 0);
        const newImageArrived = nextImageId > prevImageId && prevImageId > 0;

        const isCurrentlyOpen = c.sender_id === currentSenderId;

        if (newImageArrived) {
          flashConversation(c.sender_id);
          if (!isCurrentlyOpen) playDashboardSound('image');
          else showHumanIntervention();
        } else if (nextTime && previousTime && nextTime !== previousTime && !isCurrentlyOpen) {
          playDashboardSound('message');
        }
        if (next > prev && !newImageArrived) {
          if (!isCurrentlyOpen) playDashboardSound('review');
          else showHumanIntervention();
        }
        if (nextProblems > prevProblems) {
          flashConversation(c.sender_id);
          if (!isCurrentlyOpen) playDashboardSound('review');
        }
        pendingReviewsBySender[c.sender_id] = next;
        openProblemsBySender[c.sender_id] = nextProblems;
        latestConversationTimeBySender[c.sender_id] = nextTime;
        latestImageIdBySender[c.sender_id] = nextImageId;
      }
    } else {
      allConversations.forEach(c => {
        pendingReviewsBySender[c.sender_id] = c.pending_reviews_count || 0;
        openProblemsBySender[c.sender_id] = c.problem_count || 0;
        latestConversationTimeBySender[c.sender_id] = c.last_time || '';
        latestImageIdBySender[c.sender_id] = Number(c.last_image_id || 0);
      });
    }
    renderConversations({resetScroll: resetList || queryChanged});
    const selected = allConversations.find(c => c.sender_id === currentSenderId);
    if (selected && currentCustomer) {
      for (const key of ['pending_reviews_count', 'problem_count', 'human_attention_count', 'human_review_reason', 'human_review_priority', 'human_review_priority_rank', 'problem_reason']) currentCustomer[key] = selected[key];
      if (!conversationAIWritePending.has(currentSenderId)) {
        currentCustomer.ai_enabled = selected.ai_enabled;
        currentConversationAIEnabled = selected.ai_enabled !== 0 && selected.ai_enabled !== false;
        renderConversationAIToggle();
      }
      if (selected.human_attention_count > 0) showHumanIntervention(); else hideHumanIntervention();
    }
    if (isLoadMore && hasMoreConv) requestAnimationFrame(() => {
      const list = document.getElementById('customerList');
      if (list.scrollHeight <= list.clientHeight + 120) onCustomerListScroll();
    });
    if (INITIAL_SENDER_ID && !initialSenderOpened) {
      const exists = allConversations.some(c => c.sender_id === INITIAL_SENDER_ID);
      if (exists) {
        initialSenderOpened = true;
        selectConversation(INITIAL_SENDER_ID);
      }
    }
  } catch (e) {
    if (e.name === "AbortError" || inboxRequest !== controller) return;
    document.getElementById("inboxConnection").textContent = "تعذر التحديث";
    document.getElementById('inboxConnection').dataset.state = 'error';
    setText("topbarConnection", "تعذر التحديث");
    console.error("loadConversations error:", e);
    if (isLoadMore) {
      inboxLoadError = 'تعذر تحميل المزيد. أعد المحاولة من الزر أدناه.';
    } else inboxLoadError = 'تعذر تحديث القائمة. المحادثات المعروضة محفوظة.';
    inboxRetryOptions = {showSpinner, isLoadMore, resetList};
    if (!allConversations.length) listElement.innerHTML = '<div class="inbox-empty"><i class="bi bi-wifi-off" aria-hidden="true"></i><strong>تعذر عرض المحادثات</strong><span>تحقق من الاتصال ثم أعد المحاولة</span></div>';
  } finally {
    if (inboxRequest === controller) {
      inboxRequest = null; isLoadingMoreConv = false;
      listElement.setAttribute('aria-busy', 'false');
      listElement.classList.remove('is-filtering');
      listElement.inert = false;
      updateInboxPagination();
      if (retryChangedQuery) queueMicrotask(() => loadConversations(false, false, true));
    }
  }
}

function reviewPriorityRank(row) {
  if (!row) return 0;
  if (Number(row.human_review_priority_rank || 0) > 0) return Number(row.human_review_priority_rank);
  const p = String(row.human_review_priority || '').toLowerCase();
  if (p === 'hot_checkout') return 4;
  if (p === 'buying_question') return 3;
  if (p === 'service') return 2;
  if (String(row.human_review_reason || '').includes('🔥 حجز جاهز')) return 4;
  return Number(row.pending_reviews_count || 0) > 0 ? 1 : 0;
}

function compareInboxRows(a, b, sort = 'latest') {
  if (typeof currentFilter !== 'undefined' && currentFilter === 'problems' && (!sort || sort === 'latest')) {
    const prio = reviewPriorityRank(b) - reviewPriorityRank(a);
    if (prio) return prio;
  }
  const score = sort === 'score' ? Number(b.lead_score || 0) - Number(a.lead_score || 0) : 0;
  if (score) return score;
  const aTime = String(a.last_time || ''), bTime = String(b.last_time || '');
  const time = aTime < bTime ? -1 : aTime === bTime ? 0 : 1;
  if (time) return sort === 'oldest' ? time : -time;
  return a.sender_id < b.sender_id ? -1 : a.sender_id === b.sender_id ? 0 : 1;
}

function updateInboxPagination() {
  const button = document.getElementById('loadMoreConversationsButton');
  const status = document.getElementById('inboxLoadStatus');
  const refresh = document.getElementById('refreshInboxButton');
  if (refresh) refresh.disabled = Boolean(inboxRequest);
  if (!button || !status) return;
  button.disabled = Boolean(inboxRequest) || (!hasMoreConv && !inboxLoadError);
  button.dataset.loading = String(isLoadingMoreConv);
  button.textContent = isLoadingMoreConv ? 'جارٍ التحميل…'
    : inboxLoadError ? 'إعادة المحاولة' : hasMoreConv ? 'محادثات أقدم' : 'اكتملت القائمة';
  status.textContent = inboxLoadError || `${allConversations.length} محادثة`;
  status.dataset.error = String(Boolean(inboxLoadError));
  status.title = status.textContent;
}

function loadMoreConversations() {
  if (inboxRequest) return;
  if (inboxRetryOptions) {
    const retry = inboxRetryOptions;
    return loadConversations(retry.showSpinner, retry.isLoadMore, retry.resetList);
  }
  if (inboxLoadError && !allConversations.length) return loadConversations(true, false, true);
  return loadConversations(false, true);
}

function syncConversationFilterUI() {
  const group = document.getElementById('inboxFilterPanel');
  if (!group) return;
  const validFilters = new Set(['all', 'booked', 'problems', 'system_issues', 'unanswered','followup']);
  if (!validFilters.has(currentFilter)) currentFilter = 'all';
  group.querySelectorAll('[data-filter]').forEach(button => {
    button.classList.toggle('active', button.dataset.filter === currentFilter);
    button.setAttribute('aria-pressed', String(button.dataset.filter === currentFilter));
  });
}

function toggleAdvancedFilters(button) {
  const details = document.getElementById('advancedInboxFilters');
  details.open = !details.open;
  button.setAttribute('aria-expanded', String(details.open));
}

function setFilter(f, btn = null) {
  const requested = String(f || btn?.dataset?.filter || 'all').trim();
  currentFilter = requested || 'all';
  syncConversationFilterUI();
  refreshInboxFilters();
}

const inboxFields = {stage:'filterStage', platform:'filterPlatform', province:'filterProvince', ai:'filterAI', date_from:'filterFrom', date_to:'filterTo', sort:'filterSort'};
function inboxQuery() {
  const params = new URLSearchParams({status:currentFilter});
  if (currentStoreFilter !== 'all') params.set('store_id', currentStoreFilter);
  const q = document.getElementById('searchInput').value.trim();
  if (q) params.set('q', q);
  for (const [key,id] of Object.entries(inboxFields)) {
    const value = document.getElementById(id).value.trim();
    if (value && value !== 'all' && value !== 'latest') params.set(key,value);
  }
  return params;
}
async function loadInboxStores() {
  const revision = storeAIRevision;
  try {
    const res = await apiFetch('/api/stores');
    if (!res.ok) throw new Error('stores');
    const data = await res.json();
    applyStoreAIStates(data.stores || [], revision);
    syncActiveStoreAI();
    const select = document.getElementById('conversationStoreFilter');
    const statsSelect = document.getElementById('dashboardStatsStore');
    const options = () => [new Option('كل المتاجر','all'), ...data.stores.map(s => new Option(s.name,s.store_id))];
    select.replaceChildren(...options());
    statsSelect.replaceChildren(...options());
    select.value = currentStoreFilter;
    statsSelect.value = currentStoreFilter;
    loadStats();
  } catch { setStoreAIStatus('تعذّر تحميل المتاجر. اضغط تحديث لإعادة المحاولة.'); showToast('تعذر تحميل قائمة المتاجر؛ أعد تحديث الصفحة', 'warning'); }
}
function refreshInboxFilters() {
  clearTimeout(inboxSearchTimer);
  const from = document.getElementById('filterFrom');
  const to = document.getElementById('filterTo');
  to.setCustomValidity(from.value && to.value && from.value > to.value ? 'يجب أن يكون تاريخ النهاية بعد البداية' : '');
  if (!to.reportValidity()) return;
  const count = [...inboxQuery()].filter(([k,v]) => k !== 'sort' && v !== 'all').length;
  document.getElementById('activeFilterCount').textContent = count ? `(${count})` : '';
  inboxRequest?.abort();
  convOffset = 0; hasMoreConv = true;
  loadConversations(true, false, true);
}
function scheduleInboxSearch() { clearTimeout(inboxSearchTimer); inboxSearchTimer = setTimeout(refreshInboxFilters,300); }
function filterCustomers() { scheduleInboxSearch(); }
function setConversationStoreFilter(storeId) { currentStoreFilter = storeId || 'all'; document.getElementById('dashboardStatsStore').value = currentStoreFilter; refreshInboxFilters(); loadStats(); }
function resetInboxFilters() {
  currentFilter = 'all'; currentStoreFilter = 'all';
  document.getElementById('conversationStoreFilter').value = 'all';
  document.getElementById('searchInput').value = '';
  for (const id of Object.values(inboxFields)) {
    const el = document.getElementById(id);
    if (el.tagName === 'SELECT') el.selectedIndex = 0; else el.value = '';
  }
  document.getElementById('dashboardStatsStore').value = 'all';
  syncConversationFilterUI(); refreshInboxFilters(); loadStats();
}

function onCustomerListScroll() {
  const el = document.getElementById('customerList');
  if (!el) return;
  if (el.scrollHeight - el.scrollTop <= el.clientHeight + 100) {
    if (!inboxRequest && !inboxLoadError && hasMoreConv) {
      loadConversations(false, true);
    }
  }
}

function captureInboxPosition(el) {
  if (el.scrollTop < 8) return {top: 0, anchors: []};
  const bounds = el.getBoundingClientRect();
  const visible = [...el.children].filter(node => node.dataset.sender
    && node.getBoundingClientRect().bottom > bounds.top && node.getBoundingClientRect().top < bounds.bottom);
  return {top: el.scrollTop, anchors: visible.slice(0, 3).map(node => ({
    sender: node.dataset.sender, offset: node.getBoundingClientRect().top - bounds.top,
  }))};
}

function restoreInboxPosition(el, position, nodes) {
  for (const anchor of position.anchors) {
    const node = nodes.get(anchor.sender);
    if (node?.parentElement === el) {
      el.scrollTop += node.getBoundingClientRect().top - el.getBoundingClientRect().top - anchor.offset;
      return;
    }
  }
  el.scrollTop = position.top;
}

function renderConversations({resetScroll = false} = {}) {
  syncConversationFilterUI();
  let list = allConversations;

  const el = document.getElementById('customerList');

  const count = document.getElementById('inboxResultCount');
  const countText = `تم عرض ${list.length} محادثة`;
  if (count.textContent !== countText) count.textContent = countText;
  if (!list.length) {
    const emptyText = currentFilter === 'booked'
      ? 'لا توجد محادثات تم فيها تثبيت طلب'
      : currentFilter === 'problems'
        ? 'لا توجد محادثات تحتاج تدخلاً بشرياً'
      : currentFilter === 'unanswered'
        ? 'لا توجد رسائل بدون رد'
        : 'لا توجد محادثات';
    const empty = `<div class="inbox-empty"><i class="bi bi-chat-square-text" aria-hidden="true"></i><strong>${emptyText}</strong><span>جرّب تغيير البحث أو خيارات التصفية</span></div>`;
    if (el.innerHTML !== empty) el.innerHTML = empty;
    updateInboxPagination();
    return;
  }

  const position = resetScroll ? {top: 0, anchors: []} : captureInboxPosition(el);
  const nodes = new Map([...el.children].filter(node => node.dataset.sender).map(node => [node.dataset.sender, node]));
  for (const node of [...el.children]) if (!node.dataset.sender) node.remove();
  const wanted = new Set(list.map(c => c.sender_id));
  for (const [sender, node] of nodes) if (!wanted.has(sender)) { node.remove(); nodes.delete(sender); }
  list.forEach((c, index) => {
    const init    = (c.name || c.sender_id || '؟').slice(0, 2).toUpperCase();
    const time    = fmtTime(c.last_time);
    const badge   = c.pending_reviews_count > 0
      ? `<span class="cust-status cust-status-review" title="${esc(c.human_review_reason || 'تحتاج تدخلاً بشرياً')}"><i class="bi bi-person-exclamation"></i> مراجعة ${c.pending_reviews_count}</span>`
      : c.ai_job_error ? `<span class="cust-status cust-status-issue" title="${esc(c.ai_job_error)}">تعذر إكمال الرد</span>` : '';
    const problemBadge = c.problem_count > 0
      ? `<span class="cust-status cust-status-issue" title="${esc(c.problem_reason || 'مشكلة مفتوحة')}"><i class="bi bi-exclamation-triangle"></i> ${c.problem_count}</span>` : '';
    const adBadge = (c.ad_id || c.ref)
      ? `<span class="ad-badge"><i class="bi bi-megaphone-fill"></i></span>` : '';
    const sourceMeta = customerSourceMeta(c);
    const leadStage = c.lead_stage || 'new';
    const leadMeta = leadStage === 'booked'
      ? '<span class="cust-status cust-status-booked">تم الحجز</span>'
      : leadStage === 'hot'
        ? `<span class="cust-status cust-status-hot">جاد ${Number(c.lead_score || 0)}%</span>`
        : leadStage === 'warm'
          ? `<span class="cust-status cust-status-warm">مهتم ${Number(c.lead_score || 0)}%</span>`
          : '';
    const preview = esc(c.last_message || (c.last_image_id ? 'صورة مرفقة' : 'مرفق أو رسالة جديدة'));
    const storeId = c.store_id || 'default';
    const knownStoreNames = {default: 'لمسة ستور', khuyoot: 'خيوط', 'golden-threads': 'خيوط الذهب جملة', 'al-fatena': 'الفاتنة', 'baraah-kids': 'عالم البراءة', 'nasmat-tifl': 'نسمة طفل'};
    const storeName = c.store_name || knownStoreNames[storeId] || storeId;
    const storeBadgeClass = {'khuyoot':'store-khuyoot', 'golden-threads':'store-golden-threads', 'al-fatena':'store-fatena', 'baraah-kids':'store-baraah', 'nasmat-tifl':'store-nasma'}[storeId] || 'store-lamsa';
    let followupBadge = '';
    if (c.pending_followup_at || c.latest_followup_status === 'pending' || c.latest_followup_status === 'sending') {
      let whenText = 'قيد العمل';
      if (c.pending_followup_at) {
        const dt = new Date(c.pending_followup_at);
        if (!Number.isNaN(dt.getTime())) {
          const diffMin = Math.round((dt.getTime() - Date.now()) / 60000);
          const hhmm = dt.toLocaleTimeString('ar-IQ', {hour: '2-digit', minute: '2-digit', hour12: false});
          whenText = diffMin > 0 && diffMin < 180 ? `بعد ${diffMin} د (${hhmm})` : hhmm;
        }
      }
      followupBadge = `<span class="cust-status cust-status-followup-pending" title="موعد المتابعة: ${esc(c.pending_followup_at || '')}"><i class="bi bi-clock"></i> متابعة ${esc(whenText)}</span>`;
    } else if (c.ai_followup_sent || c.has_sent_followup) {
      let sentLabel = '';
      if (c.sent_followup_at) {
        const dt = new Date(c.sent_followup_at);
        if (!Number.isNaN(dt.getTime())) {
          sentLabel = ' ' + dt.toLocaleTimeString('ar-IQ', {hour: '2-digit', minute: '2-digit', hour12: false});
        }
      }
      followupBadge = `<span class="cust-status cust-status-followup" title="تمت المتابعة: ${esc(c.sent_followup_at || '')}"><i class="bi bi-check2-circle"></i> تمت المتابعة${esc(sentLabel)}</span>`;
    } else if (c.latest_followup_status === 'cancelled' || c.latest_followup_status === 'uncertain') {
      followupBadge = '<span class="cust-status cust-status-followup-stopped" title="المتابعة متوقفة"><i class="bi bi-pause-circle"></i> متابعة متوقفة</span>';
    }
    const markup = `
        <div class="cust-avatar">${esc(init)}${platformBadge(c.platform)}</div>
        <div class="cust-info">
          <div class="cust-row-heading"><div class="cust-name">${esc(c.name || c.sender_id)} ${adBadge}${c.manual_followup ? '<span class="manual-followup-badge">★ متابعة</span>' : ''}</div><span class="cust-time">${time}</span></div>
          <div><span class="conversation-store-badge ${storeBadgeClass}"><i class="bi bi-shop"></i> ${esc(storeName)}</span></div>
          <div class="cust-preview" dir="auto">${preview}</div>
          <div class="cust-statuses">${leadMeta}${badge}${followupBadge}${problemBadge}${c.system_issue_count > 0 ? '<span class="cust-status cust-status-issue" title="خطأ تقني أو تكرار خطوات الحجز؛ يحتاج مراجعة">مشكلة نظام</span>' : ''}</div>
          ${sourceMeta ? `<div class="cust-source">${sourceMeta}</div>` : ''}
        </div>`;
    let node = nodes.get(c.sender_id);
    if (!node) {
      node = document.createElement('div');
      node.className = 'customer-item';
      node.dataset.sender = c.sender_id;
      node.setAttribute('role', 'button'); node.tabIndex = 0;
      node.onclick = () => selectConversation(node.dataset.sender);
      node.onkeydown = event => {
        if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); node.click(); }
      };
      nodes.set(c.sender_id, node);
    }
    if (node._conversationMarkup !== markup) { node.innerHTML = markup; node._conversationMarkup = markup; }
    node.classList.toggle('active', c.sender_id === currentSenderId);
    node.classList.toggle('is-unanswered', Boolean(c.unanswered));
    node.setAttribute('aria-pressed', String(c.sender_id === currentSenderId));
    if (el.children[index] !== node) el.insertBefore(node, el.children[index] || null);
  });
  restoreInboxPosition(el, position, nodes);
  updateInboxPagination();
}

// ══ Select Conversation ════════════════════════════════════════════════════
async function selectConversation(senderId) {
  if (currentSenderId!==senderId) {
    rememberComposerDraft();
    document.getElementById('messageInput').value=composerDrafts.get(senderId)||'';
    composerRevision++;
  }
  if (currentSenderId !== senderId) { clearImage(); discardRecordedVoice(); dismissAIPreview(); hideHumanIntervention(); }
  currentSenderId = senderId;
  renderReviewCloseButtons();
  closeAllPanels();

  if (window.innerWidth <= 768) {
    document.body.classList.add('mobile-conversation-open');
    if (history.state?.dashboardConversation !== senderId) {
      const url = new URL(location.href);
      url.searchParams.set('sender_id', senderId);
      history.pushState({
        ...(history.state || {}),
        dashboardConversation: senderId,
        dashboardConversationPushed: true,
      }, '', url);
    }
  }

  document.getElementById('chatPlaceholder').style.display  = 'none';
  document.getElementById('chatContent').style.display      = 'flex';
  document.getElementById('controlPlaceholder').style.display = 'none';
  document.getElementById('controlContent').style.display   = 'block';

  const conv = allConversations.find(c => c.sender_id === senderId) || {};
  currentCustomer = conv;
  renderManualFollowup();
  syncActiveStoreAI();
  refreshActiveStoreAI().catch(() => {});
  currentConversationAIEnabled = conv.ai_enabled !== 0 && conv.ai_enabled !== false;
  const messagesReady = loadMessages(senderId);
  const productsReady = loadProducts(conv.store_id || 'default');

  const init = (conv.name || senderId || '؟').slice(0, 2).toUpperCase();
  document.getElementById('chatAvatar').textContent   = init;
  document.getElementById('chatStoreName').textContent = conv.store_name || 'المتجر غير محدد';
  document.getElementById('chatName').textContent     = conv.name || senderId;
  document.getElementById('chatSenderId').textContent = senderId;
  document.getElementById('chatAvatar').insertAdjacentHTML('beforeend', platformBadge(conv.platform));
  renderConversationAIToggle();
  renderAskAIButton();

  document.getElementById('chatAdBadge').style.display = 'none';
  renderConversationAdContext((conv.ad_id || conv.ref) ? {ad_id: conv.ad_id, ref: conv.ref} : null);

  // Customer form
  document.getElementById('custName').value     = conv.name     || '';
  document.getElementById('custPhone').value    = conv.phone    || '';
  document.getElementById('custProvince').value = conv.province || '';
  document.getElementById('custAddress').value  = conv.address  || '';
  setCustomerGenderUI(conv.gender || '');

  // Linked product
  const linkedNames = splitPipeList(conv.product_names || conv.product_name);
  const linkedIds = splitPipeList(conv.product_ids || conv.product_id);
  if (linkedNames.length) {
    document.getElementById('linkedProductInfo').innerHTML =
      linkedNames.map((name, idx) =>
        `<div class="d-flex justify-content-between align-items-center mb-1">` +
        `<div><div class="fw-semibold">${esc(name)}</div><small style="color:var(--text-muted)">${esc(linkedIds[idx] || '')}</small></div>` +
        `<button class="btn btn-sm btn-outline-danger p-1" onclick="unlinkProduct('${esc(linkedIds[idx])}')" title="إلغاء الربط"><i class="bi bi-x"></i></button>` +
        `</div>`
      ).join('<hr class="my-1" style="border-color:var(--border)">') +
      `<small style="color:var(--text-muted) d-block mt-1">` +
      (conv.ad_id ? ` | إعلان: ${esc(conv.ad_id)}` : '') +
      (conv.ref ? ` | Ref: ${esc(conv.ref)}` : '') + '</small>';
  } else {
    document.getElementById('linkedProductInfo').innerHTML =
      '<span style="color:var(--text-muted)" class="small">لا يوجد منتج مرتبط</span>';
  }

  renderConversations();
  await Promise.all([messagesReady, productsReady]);
  if (currentSenderId !== senderId) return;
  renderChatProductCard();
  await loadCustomerInstructions(senderId);
  if (currentSenderId !== senderId) return;
  const activeConv = allConversations.find(c => c.sender_id === senderId) || currentCustomer || conv;
  if (humanInterventionRequired(activeConv)) {
    showHumanIntervention();
  } else {
    hideHumanIntervention();
  }

  if (pollMsgTimer) clearInterval(pollMsgTimer);
  pollMsgTimer = setInterval(() => {
    if (currentSenderId && !document.hidden) loadMessages(currentSenderId, false);
  }, 1500);
}

// ══ Messages ═══════════════════════════════════════════════════════════════
async function loadMessages(senderId, scroll = true, older = false) {
  if (!senderId) return;
  if (messageRequest?.sender === senderId && !older) return;
  messageRequest?.controller.abort();
  const controller = new AbortController();
  const pending = {sender: senderId, controller};
  messageRequest = pending;
  const cached = messageCache.get(senderId) || {messages: [], hasOlder: false};
  if (scroll && senderId === currentSenderId) renderMessages(cached.messages, true, senderId);
  const status = document.getElementById('chatUpdateStatus');
  if (status && !cached.messages.length) status.textContent = 'جاري تحميل الرسائل…';
  const params = new URLSearchParams();
  if (cached.messages.length) params.set(older ? 'before_id' : 'after_id', older ? cached.messages[0].id : cached.messages[cached.messages.length - 1].id);
  try {
    const res = await apiFetch(`/api/conversations/${encodeURIComponent(senderId)}/messages?${params}`, {signal: controller.signal});
    if (!res.ok) throw new Error('messages');
    const data = await res.json();
    if (controller.signal.aborted) return;
    const merged = new Map(cached.messages.map(m => [m.id, m]));
    (data.messages || []).forEach(m => merged.set(m.id, m));
    for (const [id, status] of Object.entries(data.consultations || {})) {
      const message = merged.get(Number(id));
      if (message) merged.set(Number(id), {...message, consultation: status});
    }
    const messages = [...merged.values()].sort((a,b) => a.id-b.id);
    const hasOlder = older || !cached.messages.length ? Boolean(data.has_more) : cached.hasOlder;
    messageCache.set(senderId, {messages,hasOlder});
    if (messageCache.size > 10) {
      for (const key of messageCache.keys()) { if (key !== currentSenderId && key !== senderId) {messageCache.delete(key); break;} }
    }
    if (senderId === currentSenderId) {
      renderMessages(messages, scroll && !older, senderId);
      renderConversationAdContext(data.ad_context || null);
      const more = document.getElementById('loadOlderMessages');
      if (more) more.hidden = !hasOlder;
      if (status) status.textContent = 'محدّثة الآن';
    }
  } catch (e) {
    if (e.name !== 'AbortError' && senderId === currentSenderId && status) status.textContent = 'تعذر التحديث · ستتم إعادة المحاولة';
  } finally {
    if (messageRequest === pending) messageRequest = null;
  }
}

function adMatchesLinkedProduct(ad) {
  if (!ad?.ad_id || !currentCustomer) return false;
  const linked = splitPipeList(currentCustomer.product_ids || currentCustomer.product_id);
  const storeId = currentCustomer.store_id || 'default';
  const matches = allProducts.filter(product => product.store_id === storeId &&
    ((product.ad_ids || []).includes(String(ad.ad_id).trim()) ||
     (ad.ref && String(product.ref || '').trim() === String(ad.ref).trim())));
  return matches.length === 1 && linked.includes(matches[0].product_id);
}

function renderConversationAdContext(ad) {
  currentAdContext = ad;
  const panel = document.getElementById('conversationAdContext');
  if (!panel) return;
  panel.hidden = !ad || !Object.values(ad).some(Boolean);
  const compact = !panel.hidden && adMatchesLinkedProduct(ad);
  panel.classList.toggle('is-linked-ad', compact);
  const summary = document.getElementById('conversationAdSummary');
  summary.hidden = !compact;
  document.getElementById('conversationAdCopy').hidden = compact;
  document.getElementById('conversationAdId').textContent = compact ? String(ad.ad_id).trim() : '';
  summary.removeAttribute('href');
  const image = document.getElementById('conversationAdImage');
  const link = document.getElementById('conversationAdLink');
  const video = document.getElementById('conversationAdVideo');
  image.hidden = true;
  image.removeAttribute('src');
  link.hidden = true;
  link.removeAttribute('href');
  video.hidden = true;
  video.removeAttribute('href');
  document.getElementById('conversationAdTitle').textContent = '';
  document.getElementById('conversationAdDetails').textContent = '';
  if (panel.hidden) return;
  const absoluteWebUrl = value => {
    try { const u = new URL(value); return ['https:', 'http:'].includes(u.protocol) && !u.username && !u.password ? u.href : ''; }
    catch { return ''; }
  };
  const sourceUrl = absoluteWebUrl(ad.source_url);
  if (compact) {
    if (sourceUrl) summary.href = sourceUrl;
    return;
  }
  const title = ad.headline || (ad.ad_id ? 'قادم من إعلان' : 'مصدر المحادثة');
  const details = [ad.ad_id && `الإعلان: ${ad.ad_id}`,
    !ad.ad_id && ad.source_id && `المصدر: ${ad.source_id}`,
    ad.campaign_name && `الحملة: ${ad.campaign_name}`,
    ad.campaign_id && `معرّف الحملة: ${ad.campaign_id}`,
    ad.post_id && `المنشور: ${ad.post_id}`, ad.ref && `الإحالة: ${ad.ref}`,
    ad.source, ad.body, ad.ctwa_clid && `النقرة: ${ad.ctwa_clid}`].filter(Boolean).join(' · ');
  document.getElementById('conversationAdTitle').textContent = title;
  const detailNode = document.getElementById('conversationAdDetails');
  detailNode.textContent = details;
  detailNode.title = details;
  const imageUrl = absoluteWebUrl(ad.image_url);
  if (imageUrl) {
    image.onerror = () => { image.hidden = true; };
    image.src = imageUrl;
    image.hidden = false;
  }
  if (sourceUrl) { link.href = sourceUrl; link.hidden = false; }
  const videoUrl = absoluteWebUrl(ad.video_url);
  if (videoUrl) { video.href = videoUrl; video.hidden = false; }
}

function safeMediaUrl(value) {
  if (!String(value || '').trim()) return '';
  try {
    const url = new URL(String(value || ''), location.origin);
    return ['http:','https:'].includes(url.protocol) ? url.href : '';
  } catch { return ''; }
}

function mediaLoaded(element) {
  const holder = element.closest('.message-media');
  holder?.classList.remove('is-loading','has-error');
  const area = document.getElementById('messagesArea');
  if (area?.dataset.followLatest === '1') requestAnimationFrame(() => { area.scrollTop = area.scrollHeight; });
}
function mediaFailed(element) {
  const holder = element.closest('.message-media');
  holder?.classList.remove('is-loading');
  holder?.classList.add('has-error');
}
function retryMedia(button) {
  const holder = button.closest('.message-media');
  const media = holder.querySelector('img,audio,video');
  holder.classList.remove('has-error'); holder.classList.add('is-loading');
  if (media.tagName === 'IMG') media.src = media.dataset.src;
  else media.load();
}

let pendingReplyToMessage = null;
const renderedMessagesById = new Map();

function quoteSenderLabel(q) {
  if (!q) return 'رسالة';
  if (q.direction === 'incoming' || q.sender_type === 'customer') return 'رد على الزبون';
  if (q.sender_type === 'staff') return 'رد على الموظف';
  if (q.sender_type === 'ai') return 'رد على الذكاء الاصطناعي';
  return 'رد على رسالة';
}

function quoteMarkup(q) {
  if (!q) return '';
  const thumbUrl = safeMediaUrl(q.image_url);
  const thumb = thumbUrl ? `<img class="msg-quote-thumb" src="${esc(thumbUrl)}" alt="صورة مقتبسة" loading="lazy" referrerpolicy="no-referrer">` : '';
  const snippet = q.text ? q.text : (thumbUrl ? '📷 صورة' : (q.message_type === 'audio' ? '🎤 تسجيل صوتي' : (q.message_type === 'video' ? '🎬 فيديو' : 'رسالة سابقة')));
  const targetAttr = q.id ? `onclick="jumpToMessage(${Number(q.id)})" title="الانتقال إلى الرسالة الأصلية"` : 'title="الرسالة الأصلية خارج السجل المحمّل"';
  return `<button type="button" class="msg-quote" ${targetAttr}>${thumb}<span class="msg-quote-body"><span class="msg-quote-label"><i class="bi bi-reply-fill" aria-hidden="true"></i> ${esc(quoteSenderLabel(q))}</span><span class="msg-quote-text">${esc(snippet)}</span></span></button>`;
}

function jumpToMessage(messageId) {
  const area = document.getElementById('messagesArea');
  const target = area?.querySelector(`[data-message-id="${Number(messageId)}"]`);
  if (!target) {
    showToast('الرسالة الأصلية غير ظاهرة في الجزء المحمّل حالياً', 'info');
    return;
  }
  target.scrollIntoView({ behavior: 'smooth', block: 'center' });
  target.classList.remove('msg-quote-flash');
  void target.offsetWidth;
  target.classList.add('msg-quote-flash');
  setTimeout(() => target.classList.remove('msg-quote-flash'), 1500);
}

function startReplyToMessage(messageId) {
  const msg = renderedMessagesById.get(Number(messageId));
  if (!msg) return;
  pendingReplyToMessage = {
    id: msg.id,
    sender_id: currentSenderId,
    direction: msg.direction,
    sender_type: msg.sender_type,
    text: msg.text || '',
    image_url: msg.image_url || (Array.isArray(msg.media) ? (msg.media.find(it => it.type === 'image')?.url || '') : ''),
    message_type: msg.message_type,
  };
  const bar = document.getElementById('replyPreviewBar');
  const label = document.getElementById('replyPreviewSender');
  const textEl = document.getElementById('replyPreviewText');
  const thumb = document.getElementById('replyPreviewThumb');
  if (bar) bar.hidden = false;
  if (label) label.textContent = quoteSenderLabel(pendingReplyToMessage);
  if (textEl) textEl.textContent = pendingReplyToMessage.text || (pendingReplyToMessage.image_url ? '📷 صورة' : 'رسالة');
  if (thumb) {
    const u = safeMediaUrl(pendingReplyToMessage.image_url);
    if (u) { thumb.src = u; thumb.hidden = false; }
    else { thumb.hidden = true; thumb.removeAttribute('src'); }
  }
  document.getElementById('messageInput')?.focus();
}

function cancelReplyToMessage() {
  pendingReplyToMessage = null;
  const bar = document.getElementById('replyPreviewBar');
  if (bar) bar.hidden = true;
}

function messageMarkup(m) {
  if (typeof renderedMessagesById !== 'undefined') renderedMessagesById.set(Number(m.id), m);
  const media = Array.isArray(m.media) ? m.media : (messageImageUrl(m) ? [{type:'image',url:messageImageUrl(m)}] : []);
  let content = m.quoted_message ? quoteMarkup(m.quoted_message) : '';
  for (const item of media) {
    const url = safeMediaUrl(item.url);
    if (!url) continue;
    const escaped = esc(url);
    const kind = ['image','sticker','audio','video'].includes(item.type) ? item.type : 'file';
    const failure = `<div class="media-error">تعذر استعادة المرفق. إذا انتهت صلاحية رابطه الأصلي، اطلب من الزبون إعادة إرساله.<button type="button" onclick="retryMedia(this)">إعادة المحاولة</button></div>`;
    if (kind === 'image' || kind === 'sticker') {
      const description = kind === 'sticker' ? 'ملصق في المحادثة' : 'صورة في المحادثة';
      content += `<div class="message-media image-media is-loading"><span class="media-loading" role="status"><span class="spinner-border spinner-border-sm"></span> تحميل الصورة…</span><img src="${escaped}" data-src="${escaped}" class="msg-image" alt="${description}" loading="lazy" decoding="async" referrerpolicy="no-referrer" onload="mediaLoaded(this)" onerror="mediaFailed(this)" onclick="openLightbox(this.dataset.src)">${failure}</div>`;
    } else if (kind === 'audio' || kind === 'video') {
      const label = kind === 'audio' ? 'تسجيل صوتي' : 'مقطع فيديو';
      content += `<div class="message-media ${kind}-media"><div class="media-label">${label}</div><${kind} controls preload="metadata" src="${escaped}" aria-label="${label}" onloadedmetadata="mediaLoaded(this)" onerror="mediaFailed(this)" onwaiting="this.closest('.message-media').classList.add('is-loading')" oncanplay="mediaLoaded(this)"></${kind}><span class="media-loading" role="status">جاري التحميل…</span>${failure}</div>`;
    } else {
      content += `<a class="message-file" href="${escaped}" target="_blank" rel="noopener noreferrer"><i class="bi bi-paperclip"></i> فتح المرفق</a>`;
    }
  }
  if (m.text && !media.some(item => item.url === m.text.trim())) content += `<div class="msg-bubble">${esc(m.text)}</div>`;
  if (!content) content = '<div class="msg-bubble">[رسالة بلا نص أو مرفق متاح]</div>';
  const sender = m.direction === 'outgoing'
    ? (m.sender_type === 'staff' ? ((m.staff_name || 'موظف') + (m.ai_assisted ? ' · بمساعدة AI' : ''))
      : m.sender_type === 'ai' ? 'ذكاء اصطناعي' : 'مرسل غير محدد') : '';
  const consultation = m.direction === 'incoming'
    ? {running:'Sol يراجع', returned:'استشارة Sol', failed:'تعذّرت استشارة Sol'}[m.consultation] : '';
  const badge = consultation ? `<span class="msg-consultation"><i class="bi bi-stars" aria-hidden="true"></i> ${consultation}</span>` : '';
  const replyBtn = (m.id && (!window.STAFF_PERMISSIONS || window.STAFF_PERMISSIONS.reply !== false))
    ? `<button type="button" class="msg-reply-btn" onclick="startReplyToMessage(${Number(m.id)})" title="رد على هذه الرسالة" aria-label="رد على هذه الرسالة"><i class="bi bi-reply" aria-hidden="true"></i></button>` : '';
  return content + `<span class="msg-time">${sender ? `<span class="msg-sender" aria-label="مصدر الرد">${esc(sender)}</span> · ` : ''}${esc(fmtDatetime(m.created_at))}${badge}${replyBtn}</span>`;
}

const resolvingMedia = new Set();
async function resolveMessageMedia(message, sender, node) {
  const key = `${sender}:${message.id}`;
  if (resolvingMedia.has(key) || !message.media?.some(item => item.type === 'file')) return;
  resolvingMedia.add(key);
  try {
    const response = await apiFetch(`/api/conversations/${encodeURIComponent(sender)}/messages/${message.id}/media`, {method:'POST'});
    if (!response.ok) throw new Error('media lookup failed');
    const data = await response.json();
    message.media = data.media;
    if (sender === currentSenderId && node.isConnected) {
      node.innerHTML = messageMarkup(message);
      node.dataset.signature = JSON.stringify(message);
    }
  } catch (_) { resolvingMedia.delete(key); }
}

function renderMessages(messages, scroll = true, sender = currentSenderId) {
  const area = document.getElementById('messagesArea');
  const changedSender = renderedMessageSender !== sender;
  if (changedSender) { area.replaceChildren(); renderedMessageSender = sender; renderedMessagesById.clear(); cancelReplyToMessage(); }
  const atBottom = area.scrollHeight - area.scrollTop - area.clientHeight < 100;
  const oldHeight = area.scrollHeight, oldTop = area.scrollTop;
  const existing = new Map([...area.querySelectorAll('[data-message-id]')].map(el => [Number(el.dataset.messageId),el]));
  area.querySelector('.messages-empty')?.remove();
  let added = false, prepended = false;
  for (const m of messages) {
    const signature = JSON.stringify(m);
    let node = existing.get(m.id);
    if (!node) {
      node = document.createElement('div');
      node.className = `msg-wrapper ${m.direction === 'incoming' ? 'incoming' : 'outgoing'}`;
      node.classList.toggle('staff-message', m.sender_type === 'staff');
      node.dataset.messageId = m.id;
      const next = [...area.children].find(el => Number(el.dataset.messageId) > m.id);
      area.insertBefore(node, next || null);
      added = true; prepended ||= Boolean(next);
    }
    if (node.dataset.signature !== signature) {
      node.classList.toggle('staff-message', m.sender_type === 'staff');
      node.innerHTML = messageMarkup(m);
      node.dataset.signature = signature;
      node.querySelectorAll('img').forEach(img => { if (img.complete && img.naturalWidth) mediaLoaded(img); });
      resolveMessageMedia(m, sender, node);
    }
  }
  if (!messages.length) area.innerHTML = '<div class="messages-empty text-center small py-4">لا توجد رسائل محمّلة بعد</div>';
  if (scroll || changedSender || (atBottom && added && !prepended)) {
    area.dataset.followLatest = '1';
    area.scrollTop = area.scrollHeight;
    document.getElementById('newMessagesButton').hidden = true;
  } else if (prepended) { area.dataset.followLatest = '0'; area.scrollTop = oldTop + area.scrollHeight - oldHeight; }
  else if (added) document.getElementById('newMessagesButton').hidden = false;
}

function scrollToLatestMessage() {
  const area = document.getElementById('messagesArea'); area.dataset.followLatest = '1'; area.scrollTop = area.scrollHeight;
  document.getElementById('newMessagesButton').hidden = true;
}

// ══ Human Intervention (single unified dialog) ════════════════════════════
let _hiBusy = false;
let _hiModalInstance = null;

function _hiSetBusy(busy, btnId = null) {
  _hiBusy = busy;
  ['hiBtnLinkProduct', 'hiBtnUnavailable', 'hiBtnCloseImageReview', 'hiBtnAskAI', 'hiBtnSendDirect', 'hiBtnCloseReview']
    .forEach(id => {
      const b = document.getElementById(id);
      if (b) b.disabled = busy;
    });
  if (btnId && busy) {
    const b = document.getElementById(btnId);
    if (b) b.innerHTML = '<span class="spinner-border spinner-border-sm" role="status" style="width:14px;height:14px;"></span> جاري…';
  }
  renderReviewCloseButtons();
}

function _hiResetButtons() {
  const map = {
    hiBtnLinkProduct: '<i class="bi bi-link me-1"></i>ربط المنتج وإرسال رد',
    hiBtnUnavailable: '<i class="bi bi-x-circle me-1"></i>غير متوفر — أبلغ الزبون',
    hiBtnCloseImageReview: '<i class="bi bi-check2-circle me-1"></i>إغلاق المراجع البشري',
    hiBtnAskAI: '<i class="bi bi-robot me-1"></i>أعد صياغة بالـ AI واعرض الاقتراح',
    hiBtnSendDirect: '<i class="bi bi-send me-1"></i>أرسل النص مباشرة',
    hiBtnCloseReview: '<i class="bi bi-check2-circle me-1"></i>أغلق المراجعة فقط',
  };
  Object.entries(map).forEach(([id, html]) => {
    const b = document.getElementById(id);
    if (b) { b.disabled = false; b.innerHTML = html; }
  });
  renderReviewCloseButtons();
}

function _hiCurrentMode() {
  const conv = allConversations.find(c => c.sender_id === currentSenderId) || {};
  const lastImg = Number(conv.last_image_id || 0);
  const lastNonImage = Number(conv.last_incoming_id || 0); // optional
  const linkedNames = splitPipeList(conv.product_names || conv.product_name);
  const hasPending = Number(conv.pending_reviews_count || 0) > 0;
  // If image is the latest incoming and no product linked yet → image mode
  if (hasPending && lastImg && !linkedNames.length) return 'image';
  return 'text';
}

function humanInterventionRequired(conversation) {
  if (!conversation) return false;
  // A server-provided total takes precedence over older individual counters.
  if (conversation.human_attention_count !== undefined && conversation.human_attention_count !== null) {
    return Number(conversation.human_attention_count) > 0;
  }
  return ['pending_reviews_count', 'problem_count', 'system_issue_count']
    .some(field => Number(conversation[field] || 0) > 0);
}

function _hiShowBanner(visible, mode = 'text') {
  const banner = document.getElementById('hiBanner');
  if (!banner) return;
  banner.hidden = !visible;
  if (!visible) { banner.style.display = 'none'; return; }
  banner.style.display = 'flex';
  const titleEl = document.getElementById('hiBannerTitle');
  const subEl = document.getElementById('hiBannerSub');
  if (mode === 'image') {
    titleEl.textContent = 'الزبون أرسل صورة — يحتاج ربط منتج';
    subEl.textContent = 'AI متوقف لهذه المحادثة. اضغط لاختيار المنتج.';
  } else {
    titleEl.textContent = 'تدخل بشري مطلوب';
    subEl.textContent = 'اضغط لفتح خيارات المعالجة';
  }
}

function showHumanIntervention() {
  const conversation = allConversations.find(c => c.sender_id === currentSenderId) || currentCustomer;
  if (!currentSenderId || !humanInterventionRequired(conversation)) { hideHumanIntervention(); return; }
  const mode = _hiCurrentMode();
  _hiShowBanner(true, mode);
  // الصوت يُشغّل فقط من loadConversations/loadMessages عند المحادثات الأخرى.
  // داخل المحادثة المفتوحة لا نُصدر صوتاً، فقط شارة بصرية.
}

function hideHumanIntervention() {
  _hiShowBanner(false);
}

function _hiPopulateProducts() {
  const sel = document.getElementById('hiUnifiedProduct');
  if (!sel) return;
  const conv = allConversations.find(c => c.sender_id === currentSenderId) || {};
  const linked = splitPipeList(conv.product_ids || conv.product_id);
  sel.innerHTML = '<option value="">— اختر منتجاً —</option>' +
    allProducts.map(p =>
      `<option value="${esc(p.product_id)}" ${linked.includes(p.product_id) ? 'selected' : ''}>` +
      `${esc(p.product_name)} — ${esc(p.price || '')} (${esc(p.stock || '')})</option>`
    ).join('');
}

function _hiPopulateTextProducts() {
  const sel = document.getElementById('hiTextProduct');
  if (!sel) return;
  const conv = allConversations.find(c => c.sender_id === currentSenderId) || {};
  const linked = splitPipeList(conv.product_ids || conv.product_id);
  const placeholder = linked.length
    ? `— مربوط حالياً: ${linked.join(', ')} —`
    : '— اختر منتجاً (اختياري) —';
  sel.innerHTML = `<option value="">${esc(placeholder)}</option>` +
    allProducts.map(p =>
      `<option value="${esc(p.product_id)}">` +
      `${esc(p.product_name)} — ${esc(p.price || '')} (${esc(p.stock || '')})</option>`
    ).join('');
  const hint = document.getElementById('hiTextProductHint');
  if (hint) hint.style.display = linked.length ? 'none' : 'block';
}

function openInterventionDialog() {
  if (!currentSenderId) { showToast('اختر محادثة أولاً', 'warning'); return; }
  const mode = _hiCurrentMode();
  document.getElementById('hiModeImage').style.display = mode === 'image' ? 'block' : 'none';
  document.getElementById('hiModeText').style.display  = mode === 'text'  ? 'block' : 'none';
  document.getElementById('hiModalTitle').textContent = mode === 'image'
    ? 'صورة من الزبون — ربط المنتج' : 'تدخل بشري';

  const alertBox = document.getElementById('hiAlertBox');
  alertBox.style.display = 'none';
  alertBox.textContent = '';

  _hiResetButtons();
  if (mode === 'image') {
    _hiPopulateProducts();
  } else {
    _hiPopulateTextProducts();
    document.getElementById('hiUnifiedText').value = document.getElementById('aiInstructions')?.value || '';
    setHIGenderUI((currentCustomer && currentCustomer.gender) || '');
  }

  if (!_hiModalInstance) {
    _hiModalInstance = new bootstrap.Modal(document.getElementById('interventionModal'));
  }
  _hiModalInstance.show();
}

function _hiCloseModal() {
  if (_hiModalInstance) _hiModalInstance.hide();
}

async function hiLinkProduct() {
  if (_hiBusy || !currentSenderId) return;
  const senderId = currentSenderId;
  const sel = document.getElementById('hiUnifiedProduct');
  const pid = sel.value;
  if (!pid) { showToast('اختر منتجاً أولاً', 'warning'); return; }
  _hiSetBusy(true, 'hiBtnLinkProduct');
  try {
    const res = await apiFetch(`/api/conversations/${senderId}/link_product`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ product_id: pid, async: true }),
    });
    const data = await waitForAIJob(res, senderId);
    if (senderId !== currentSenderId) return;
    if (!data.ok) {
      showToast('فشل ربط المنتج: ' + (data.error || ''), 'danger');
      return;
    }
    const sent = data.auto_reply && data.auto_reply.sent;
    const answered = data.auto_reply?.reason === 'already_answered';
    const reasons = {already_answered: 'آخر رسالة مجاوب عليها بالفعل.',
      already_handled: 'ماكو رسالة معلّقة قابلة لإعادة الرد.',
      conversation_changed: 'وصلت رسالة جديدة أثناء الربط.'};
    showToast(sent ? 'تم ربط المنتج وإرسال رد' : answered && data.ai_resumed
      ? 'تم ربط المنتج. صوف شغّال وينتظر رسالة الزبون الجاية.' : data.error ||
      `تم ربط المنتج. ${reasons[data.auto_reply?.reason] || 'ما انرسل رد تلقائي.'}`, sent || answered ? 'success' : 'warning');
    if (sent || answered) {
      _hiCloseModal();
      if (sent) hideHumanIntervention();
    }
    await loadConversations(false);
    await loadMessages(currentSenderId);
    await refreshLinkedProductSync();
  } catch (e) {
    showToast('خطأ: ' + e.message, 'danger');
  } finally {
    _hiSetBusy(false);
    _hiResetButtons();
  }
}

async function hiMarkUnavailable() {
  if (_hiBusy || !currentSenderId) return;
  const senderId = currentSenderId;
  _hiSetBusy(true, 'hiBtnUnavailable');
  try {
    if (!await finishHumanReview(senderId, {confirmCompletion: false})) return;
    if (senderId !== currentSenderId) return;
    await sendMessage('حبيبتي للأسف هذا الموديل غير متوفر حالياً 🌸 إذا تحبين أقترحلج موديل مشابه؟');
    showToast('تم إخبار الزبون بعدم التوفر', 'info');
    _hiCloseModal();
    hideHumanIntervention();
    await loadMessages(senderId);
  } catch (e) {
    showToast('خطأ: ' + e.message, 'danger');
  } finally {
    _hiSetBusy(false);
    _hiResetButtons();
  }
}

async function _hiSilentLinkIfChosen() {
  const sel = document.getElementById('hiTextProduct');
  if (!sel) return;
  const pid = (sel.value || '').trim();
  if (!pid) return;
  const response = await apiFetch(`/api/conversations/${currentSenderId}/link_product`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ product_id: pid, silent: true }),
  });
  const result = await response.json();
  if (!response.ok || !result.ok) throw new Error(result.error || 'تعذر حفظ المنتج المحدد');
  await refreshLinkedProductSync();
}

async function _hiSyncGenderIfChosen() {
  const gender = getSelectedGender('hiGender');
  if (gender === undefined) return;
  // فقط احفظ إذا اختلف عن المخزن في الذاكرة
  const current = (currentCustomer && currentCustomer.gender) || '';
  if ((current || '') === (gender || '')) return;
  await setCustomerGenderQuick(gender);
}

async function hiAskAI() {
  if (_hiBusy || !currentSenderId) return;
  const senderId = currentSenderId;
  const text = (document.getElementById('hiUnifiedText').value || '').trim();
  const helperSource={text:document.getElementById('hiUnifiedText').value,revision:helperDraftRevision};
  const selectedProductId = (document.getElementById('hiTextProduct').value || '').trim();
  _hiSetBusy(true, 'hiBtnAskAI');
  try {
    await _hiSyncGenderIfChosen();
    if (senderId !== currentSenderId) return;
    await _hiSilentLinkIfChosen();
    if (senderId !== currentSenderId) return;
    await askAI({
      staffAction: true,
      helperSource,
      text,
      allowEmpty: true,
      rewriteMode: Boolean(text),
      productId: selectedProductId || undefined,
      extraInstructions: text
        ? 'مدخلات المشرف التالية هي مسودة أو توجيه للرد. أعد صياغتها باللهجة المناسبة للزبون، والتزم بسياق المحادثة ولا تضف معلومة غير مؤكدة.'
        : 'لم يكتب المشرف أي نص. حلل آخر رسائل المحادثة وسياق المنتج المرتبط إن وجد، ثم اكتب الرد الصحيح والمختصر للزبون.',
    });
    _hiCloseModal();
  } catch (e) {
    showToast('خطأ AI: ' + e.message, 'danger');
  } finally {
    _hiSetBusy(false);
    _hiResetButtons();
  }
}

async function hiSendDirect() {
  if (_hiBusy || !currentSenderId) return;
  const senderId = currentSenderId;
  let messageSent = false;
  const text = (document.getElementById('hiUnifiedText').value || '').trim();
  const helperSource={text:document.getElementById('hiUnifiedText').value,revision:helperDraftRevision};
  if (!text) { showToast('اكتب نصاً أولاً', 'warning'); return; }
  _hiSetBusy(true, 'hiBtnSendDirect');
  try {
    await _hiSyncGenderIfChosen();
    if (senderId !== currentSenderId) return;
    await _hiSilentLinkIfChosen();
    if (senderId !== currentSenderId) return;
    const sent = await sendMessage(text);
    messageSent = sent;
    if (sent) {
      if (senderId===currentSenderId && helperDraftRevision===helperSource.revision
          && document.getElementById('hiUnifiedText').value===helperSource.text) {
        document.getElementById('hiUnifiedText').value='';
      }
      await finishHumanReview(senderId, {confirmCompletion: false});
      if (senderId === currentSenderId) _hiCloseModal();
    }
  } catch (e) {
    showToast((messageSent ? 'تم إرسال الرد، لكن تعذر إغلاق المراجعة: ' : 'خطأ: ') + e.message, messageSent ? 'warning' : 'danger');
  } finally {
    _hiSetBusy(false);
    _hiResetButtons();
  }
}

async function hiCloseReview() {
  if (_hiBusy || !currentSenderId) return;
  const senderId = currentSenderId;
  _hiSetBusy(true, 'hiBtnCloseReview');
  try {
    if (!await finishHumanReview(senderId)) return;
    showToast('تم إغلاق المراجعة', 'success');
    if (senderId === currentSenderId) _hiCloseModal();
  } catch (e) {
    showToast('خطأ: ' + e.message, 'danger');
  } finally {
    _hiSetBusy(false);
    _hiResetButtons();
  }
}

async function refreshLinkedProductSync() {
  if (!currentSenderId) return;
  const conv = allConversations.find(c => c.sender_id === currentSenderId);
  if (!conv) return;
  currentCustomer = conv;
  const linkedNames = splitPipeList(conv.product_names || conv.product_name);
  const linkedIds = splitPipeList(conv.product_ids || conv.product_id);
  const linkedBox = document.getElementById('linkedProductInfo');
  if (linkedBox) {
    linkedBox.innerHTML = linkedNames.length
      ? linkedNames.map((name, idx) =>
          `<div class="d-flex justify-content-between align-items-center mb-1">` +
          `<div><div class="fw-semibold">${esc(name)}</div><small style="color:var(--text-muted)">${esc(linkedIds[idx] || '')}</small></div>` +
          `<button class="btn btn-sm btn-outline-danger p-1" onclick="unlinkProduct('${esc(linkedIds[idx])}')" title="إلغاء الربط"><i class="bi bi-x"></i></button>` +
          `</div>`
        ).join('<hr class="my-1" style="border-color:var(--border)">')
      : '<span style="color:var(--text-muted)" class="small">لا يوجد منتج مرتبط</span>';
  }
  const productSelect = document.getElementById('productSelect');
  if (productSelect) {
    [...productSelect.options].forEach(o => { o.selected = linkedIds.includes(o.value); });
  }
  const hiSel = document.getElementById('hiUnifiedProduct');
  if (hiSel) {
    [...hiSel.options].forEach(o => { o.selected = linkedIds.includes(o.value); });
  }
  if (typeof currentConversationAIEnabled !== 'undefined') {
    currentConversationAIEnabled = conv.ai_enabled !== 0 && conv.ai_enabled !== false;
    renderConversationAIToggle();
  }
  renderChatProductCard();
}

async function resolveWithAI() {
  if (!currentSenderId) { showToast('اختر محادثة أولاً', 'warning'); return; }
  openInterventionDialog();
}

// ══ Lightbox ═══════════════════════════════════════════════════════════════
function openLightbox(url) {
  const overlay = document.createElement('div');
  overlay.className = 'lightbox-overlay';
  overlay.onclick = () => overlay.remove();
  overlay.innerHTML = `<img src="${esc(url)}" referrerpolicy="no-referrer">`;
  document.body.appendChild(overlay);
}

// ══ Send Message ═══════════════════════════════════════════════════════════
let _isSending = false;
let _isAskingAI = false;
function _setSendingState(busy) {
  _isSending = busy;
  const sendBtn  = document.getElementById('sendBtn');
  const aiBtn    = document.getElementById('askAIBtn');
  const sendAIBtn = document.getElementById('sendAIBtn');
  if (sendBtn) {
    sendBtn.disabled = busy;
    sendBtn.innerHTML = busy
      ? '<span class="spinner-border spinner-border-sm" role="status"></span>'
      : '<i class="bi bi-send-fill"></i><span>إرسال</span>';
  }
  if (typeof renderComposerImages === 'function') renderComposerImages();
  if (aiBtn)    aiBtn.disabled = busy || !canUseAI();
  if (sendAIBtn) sendAIBtn.disabled = busy;
  renderAIActionButtons();
}

async function sendMessage(text = null, imgUrl = null) {
  if (!currentSenderId) return;
  if (_isSending) { showToast('جاري الإرسال... انتظر', 'warning'); return; }

  const sendingTo = currentSenderId;
  const sendingRevision = composerRevision;
  const helperSource = text===null && aiPendingSource?.inComposer ? aiPendingSource : null;
  const generation = imageUploadGeneration;
  const txt = text !== null ? text : (document.getElementById('messageInput').value || '').trim();
  _setSendingState(true);
  try {
    if (imgUrl === null && !await waitForComposerImages()) return false;
    if (currentSenderId !== sendingTo || (imgUrl === null && generation !== imageUploadGeneration)) return false;
    const images = imgUrl !== null ? [imgUrl] : composerImages.map(item => item.url);
    if (!txt && !images.length) { showToast('اكتب رسالة أو اختر صورة', 'warning'); return false; }
    const replyToId = (pendingReplyToMessage && pendingReplyToMessage.sender_id === sendingTo) ? pendingReplyToMessage.id : null;
    if (imgUrl === null) {
      const signature = JSON.stringify([sendingTo,txt,images,replyToId]);
      if (composerSendIdentity?.signature !== signature) composerSendIdentity = {signature,id:globalThis.crypto?.randomUUID?.() || Date.now().toString(36)+Math.random().toString(36).slice(2)};
    }
    const payloadBody = imgUrl !== null ? {text:txt,image_url:imgUrl} : {text:txt,image_urls:images,client_send_id:composerSendIdentity.id};
    if (replyToId) payloadBody.reply_to_message_id = replyToId;
    const res  = await apiFetch(`/api/conversations/${encodeURIComponent(sendingTo)}/send`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payloadBody),
    });
    const data = await res.json();
    if (res.ok && data.ok) {
      if ('ai_enabled' in data) applyInboxAttention(sendingTo, data);
      if (currentSenderId===sendingTo && helperSource && helperDraftRevision===helperSource.revision
          && document.getElementById('hiUnifiedText').value===helperSource.text) {
        document.getElementById('hiUnifiedText').value='';
        if (aiPendingSource===helperSource) aiPendingSource=null;
      }
      if (currentSenderId === sendingTo && imgUrl === null && generation === imageUploadGeneration) {
        if (sendingRevision === composerRevision && document.getElementById('messageInput').value.trim() === txt) {
          document.getElementById('messageInput').value = '';
          rememberComposerDraft();
        }
        clearImage();
        cancelReplyToMessage();
        composerSendIdentity = null;
      }
      if (data.warning) showToast(data.warning, 'warning');
      else showToast('تم الإرسال', 'success');
      await loadMessages(sendingTo, currentSenderId === sendingTo);
      return true;
    } else {
      const detail = data.warning || data.error || 'مزود الرسائل لم يؤكد الإرسال';
      showToast('فشل الإرسال: ' + detail, 'danger');
      if (data.sent_image_urls?.length || data.text_sent) await loadMessages(sendingTo, currentSenderId === sendingTo);
      return false;
    }
  } catch (e) { showToast('خطأ: ' + e.message, 'danger'); return false; }
  finally { _setSendingState(false); }
}

async function testManyChat() {
  try {
    const res = await apiFetch('/api/chatwoot/test');
    const data = await res.json();
    if (data.ok) {
      showToast(`Chatwoot متصل — ${data.status_code || ''}`, 'success');
    } else {
      showToast('Chatwoot غير متصل: ' + (data.message || data.error || data.reason || data.status || 'unknown'), 'danger');
    }
  } catch (e) { showToast('فشل اختبار Chatwoot: ' + e.message, 'danger'); }
}

// ══ Ask AI ═════════════════════════════════════════════════════════════════
// Catalog image upload moved to /settings/catalog page

async function waitForAIJob(response, senderId) {
  let data = await response.json();
  if (!response.ok) throw new Error(data.error || 'تعذر بدء المعالجة');
  if (!data.job_id) return data;
  const jobId = data.job_id;
  showToast('جاري تجهيز الرد في الخلفية...', 'info');
  for (let attempt = 0; attempt < 600; attempt++) {
    const poll = await apiFetch(`/api/conversations/${senderId}/ai_job/${jobId}`);
    data = await poll.json();
    if (!poll.ok) throw new Error(data.error || 'تعذر قراءة حالة المعالجة');
    if (['done', 'failed', 'dismissed'].includes(data.status)) return data.result || {};
    await new Promise(resolve => setTimeout(resolve, 1000));
  }
  throw new Error('المهمة ما زالت محفوظة بالسيرفر. أعد فتح الاقتراح لقراءة النتيجة.');
}

async function askAI(options = {}) {
  if (!currentSenderId) return;
  const senderId = currentSenderId;
  const initialDraft = document.getElementById('messageInput').value;
  const initialRevision = composerRevision;
  if (_isAskingAI) { showToast('جاري تجهيز اقتراح AI...', 'warning'); return; }
  if (!canUseAI() && !options.staffAction) {
    const reason = !globalAIEnabled
      ? 'AI متوقف حالياً من الزر الرئيسي'
      : 'AI متوقف في هذه المحادثة. شغّله من زر المحادثة أولاً';
    showToast(reason, 'warning');
    renderAskAIButton();
    renderAIActionButtons();
    return;
  }
  const autonomous = options.text === undefined;
  const text = autonomous ? '' : String(options.text || '').trim();
  const allowEmpty = autonomous || Boolean(options.allowEmpty);
  if (!text && !allowEmpty) {
    showToast('اكتب نصاً في حقل الرسالة حتى يعيد AI صياغته', 'warning');
    return;
  }
  const savedInstructions = options.extraInstructions !== undefined
    ? String(options.extraInstructions || '').trim()
    : document.getElementById('aiInstructions').value.trim();
  const rewriteInstruction = text
    ? 'قم بإعادة صياغة النص الموجود في رسالة المشرف فقط، مع الالتزام بباقي التعليمات والقواعد المحفوظة. لا تضف سؤالاً جديداً إذا كان الزبون أجاب عليه سابقاً.'
    : 'لا توجد رسالة من المشرف. حلل آخر رسائل الزبون وسياق المحادثة والمنتج المرتبط إن وجد، ثم حضر الرد الأنسب بدون اختراع تفاصيل.';
  const extraInstructions = savedInstructions
    ? `${savedInstructions}\n\n${rewriteInstruction}`
    : rewriteInstruction;
  const productId        = options.productId !== undefined ? options.productId : document.getElementById('productSelect').value;

  const btn = document.getElementById('askAIBtn');
  _isAskingAI = true;
  btn.disabled = true;
  btn.innerHTML = '<div class="spinner-border spinner-border-sm text-white" style="width:14px;height:14px;"></div>';

  try {
    const res  = await apiFetch(`/api/conversations/${senderId}/ask_ai`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ text, extra_instructions: extraInstructions, product_id: productId, allow_empty: allowEmpty, async: true,
        mode: options.rewriteMode && text ? 'rewrite' : 'conversation' }),
    });
    const data = await waitForAIJob(res, senderId);
    if (senderId !== currentSenderId) return;
    if (data.reply) {
      if (autonomous && !initialDraft && initialRevision===composerRevision && !document.getElementById('messageInput').value) {
        const composer = document.getElementById('messageInput');
        composer.value = data.reply;
        rememberComposerDraft();
        composer.focus();
        composer.setSelectionRange(composer.value.length, composer.value.length);
        showToast('تم تحليل المحادثة وصياغة رد جاهز للمراجعة', 'success');
      } else {
        aiPendingReply = data.reply;
        aiPendingSource = options.helperSource || null;
        document.getElementById('aiReplyText').textContent = data.reply;
        document.getElementById('aiReplyPreview').style.display = 'block';
      }
    } else {
      showToast(data.error || 'AI لم يستطع الرد — يمكنك التدخل يدوياً', 'warning');
      showHumanIntervention();
    }
  } catch (e) { showToast('خطأ AI: ' + e.message, 'danger'); }
  finally {
    _isAskingAI = false;
    renderAskAIButton();
  }
}

function renderManualFollowup() {
  const button=document.getElementById('manualFollowupBtn');
  if (!button) return;
  const enabled=Boolean(currentCustomer?.manual_followup);
  button.dataset.enabled=String(enabled);button.setAttribute('aria-pressed',String(enabled));
  button.textContent=enabled?'★ قيد المتابعة':'☆ متابعة';
}
async function toggleManualFollowup() {
  const sender=currentSenderId,button=document.getElementById('manualFollowupBtn');
  if (!sender || button.disabled) return;
  button.disabled=true;
  try {
    const response=await apiFetch(`/api/conversations/${encodeURIComponent(sender)}/manual_followup`,{
      method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({enabled:!Boolean(currentCustomer?.manual_followup)})});
    const data=await response.json();if(!response.ok)throw Error(data.error||'تعذر حفظ المتابعة');
    const row=allConversations.find(c=>c.sender_id===sender);if(row)row.manual_followup=data.manual_followup;
    if(sender===currentSenderId){currentCustomer.manual_followup=data.manual_followup;renderManualFollowup();}
    inboxMutationRevision++;
    if(currentFilter==='followup'&&!data.manual_followup)allConversations=allConversations.filter(c=>c.sender_id!==sender);
    renderConversations();
  } catch(error){showToast(error.message,'danger');} finally {button.disabled=false;}
}

function renderChatProductCard() {
  renderConversationAdContext(currentAdContext);
  const card = document.getElementById('chatProductCard');
  if (!card) return;
  const ids = splitPipeList(currentCustomer?.product_ids || currentCustomer?.product_id);
  const names = splitPipeList(currentCustomer?.product_names || currentCustomer?.product_name);
  card.replaceChildren(); card.hidden = !ids.length && !names.length;
  if (card.hidden) return;
  const product = allProducts.find(item => ids.includes(item.product_id));
  const url = product && safeMediaUrl(productImageList(product)[0]);
  if (url) { const img = document.createElement('img'); img.src=url; img.alt=product.product_name; img.onerror=()=>img.remove(); card.append(img); }
  else { const icon=document.createElement('i'); icon.className='bi bi-bag product-card-icon'; card.append(icon); }
  const copy=document.createElement('span'), title=document.createElement('strong'), detail=document.createElement('small');
  title.textContent=names.join('، ') || product?.product_name || 'المنتج المرتبط';
  detail.textContent=ids.length > 1 ? `${ids.length} منتجات مرتبطة` : product?.price ? `${product.price} د.ع` : 'تفاصيل المنتج';
  copy.append(title,detail);
  const arrow=document.createElement('i'); arrow.className='bi bi-chevron-left'; card.append(copy,arrow);
}

function resetConversationView() {
  rememberComposerDraft();
  clearImage();
  discardRecordedVoice();
  currentSenderId = null;
  currentCustomer = null;
  renderConversationAdContext(null);
  syncActiveStoreAI();
  document.body.classList.remove('mobile-conversation-open');
  if (pollMsgTimer) {
    clearInterval(pollMsgTimer);
    pollMsgTimer = null;
  }
  document.getElementById('chatContent').style.display = 'none';
  document.getElementById('chatPlaceholder').style.display = 'flex';
  document.getElementById('controlContent').style.display = 'none';
  document.getElementById('controlPlaceholder').style.display = 'block';
  closeAllPanels();
  renderConversations();
}

function closeMobileConversation(fromPopState = false) {
  if (window.innerWidth > 768) return;
  if (!fromPopState && history.state?.dashboardConversationPushed) {
    history.back();
    return;
  }
  if (!fromPopState) {
    const url = new URL(location.href);
    url.searchParams.delete('sender_id');
    const nextState = {...(history.state || {})};
    delete nextState.dashboardConversation;
    delete nextState.dashboardConversationPushed;
    history.replaceState(nextState, '', url);
  }
  resetConversationView();
}

function applyReplyShortcut(type) {
  const templates = {
    price: 'السعر موضح حسب الموديل المرتبط. تحبين أثبت لج الطلب؟',
    delivery: 'التوصيل متوفر لكل محافظات العراق بـ5 آلاف، والفحص عند الاستلام 🌸',
    details: 'حتى أثبت الطلب أرسلي رقم الهاتف والمحافظة والعنوان الكامل، ويا اللون والقياس المطلوب.',
    confirm: 'تمام، أتأكد من القطع واللون والقياس وأثبت الطلب إلج الآن 🌸',
    unavailable: 'هذا الموديل غير متوفر حالياً، تحبين أقترح لج أقرب موديل متوفر؟'
  };
  const input = document.getElementById('messageInput');
  input.value = templates[type] || '';
  input.focus();
  input.setSelectionRange(input.value.length, input.value.length);
}

async function sendAIReply() {
  if (!aiPendingReply) return;
  const senderId = currentSenderId;
  const reply = aiPendingReply;
  const source = aiPendingSource;
  const sent = await sendMessage(reply);
  if (!sent) return;
  if (senderId===currentSenderId && source && helperDraftRevision===source.revision
      && document.getElementById('hiUnifiedText').value===source.text) {
    document.getElementById('hiUnifiedText').value='';
  }
  try {
    await finishHumanReview(senderId, {confirmCompletion: false});
  } catch (e) {
    showToast('تم إرسال الرد، لكن تعذر إغلاق المراجعة: ' + e.message, 'warning');
  }
  if (senderId===currentSenderId && aiPendingReply===reply) dismissAIPreview();
}
function editAIReply() {
  if (aiPendingReply) {
    const source=aiPendingSource;
    document.getElementById('messageInput').value=aiPendingReply;
    dismissAIPreview();
    if (source) aiPendingSource={...source,inComposer:true};
  }
}
function dismissAIPreview() {
  aiPendingReply = null;
  aiPendingSource = null;
  document.getElementById('aiReplyPreview').style.display = 'none';
}

// ══ Improve Message (independent of AI on/off) ════════════════════════════
let _isImproving = false;
async function improveMessage() {
  if (_isImproving || !currentSenderId) return;
  const senderId = currentSenderId;
  const ta = document.getElementById('messageInput');
  const text = (ta.value || '').trim();
  if (!text) {
    showToast('اكتب نصاً قبل التحسين', 'warning');
    return;
  }
  const btn = document.getElementById('improveBtn');
  _isImproving = true;
  if (btn) {
    btn.disabled = true;
    btn.innerHTML = '<span class="spinner-border spinner-border-sm" role="status" style="width:14px;height:14px;"></span>';
  }
  try {
    const res = await apiFetch(`/api/conversations/${senderId}/ask_ai`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ text, mode: 'rewrite', async: true, product_id: document.getElementById('productSelect').value }),
    });
    const data = await waitForAIJob(res, senderId);
    if (senderId !== currentSenderId || ta.value.trim() !== text) return;
    if (data.reply) {
      ta.value = data.reply;
      ta.focus();
      showToast('تم تحسين النص', 'success');
    } else {
      showToast(data.error || 'فشل تحسين النص', 'danger');
    }
  } catch (e) {
    showToast('خطأ في التحسين: ' + e.message, 'danger');
  } finally {
    _isImproving = false;
    if (btn) {
      btn.disabled = false;
      btn.innerHTML = '<i class="bi bi-magic"></i>';
    }
  }
}

// ══ Image Upload ═══════════════════════════════════════════════════════════
async function prepareComposerImage(file) {
  if (file.size <= 1024 * 1024 || typeof createImageBitmap !== 'function') return file;
  let bitmap;
  try {
    bitmap = await createImageBitmap(file);
    const scale = Math.min(1, 2048 / Math.max(bitmap.width, bitmap.height));
    const canvas = document.createElement('canvas');
    canvas.width = Math.max(1, Math.round(bitmap.width * scale));
    canvas.height = Math.max(1, Math.round(bitmap.height * scale));
    canvas.getContext('2d').drawImage(bitmap, 0, 0, canvas.width, canvas.height);
    const type = file.type === 'image/png' ? 'image/png' : 'image/jpeg';
    const blob = await new Promise(resolve => canvas.toBlob(resolve, type, 0.86));
    if (!blob || blob.size >= file.size) return file;
    return new File([blob], type === 'image/png' ? 'attachment.png' : 'attachment.jpg', {type});
  } catch (_) { return file; }
  finally { bitmap?.close(); }
}

// ══ Customer Info ══════════════════════════════════════════════════════════
function getSelectedGender(groupName) {
  const el = document.querySelector(`input[name="${groupName}"]:checked`);
  return el ? (el.value || '') : '';
}

function setCustomerGenderUI(gender) {
  const value = (gender || '').toLowerCase();
  const ids = { 'male': 'custGenderMale', 'female': 'custGenderFemale', '': 'custGenderUnknown' };
  const id = ids[value] || 'custGenderUnknown';
  const el = document.getElementById(id);
  if (el) el.checked = true;
}

function setHIGenderUI(gender) {
  const value = (gender || '').toLowerCase();
  const ids = { 'male': 'hiGenderMale', 'female': 'hiGenderFemale', '': 'hiGenderUnknown' };
  const id = ids[value] || 'hiGenderUnknown';
  const el = document.getElementById(id);
  if (el) el.checked = true;
}

async function saveCustomerInfo() {
  if (!currentSenderId) return;
  const data = {
    name:     document.getElementById('custName').value.trim(),
    phone:    document.getElementById('custPhone').value.trim(),
    province: document.getElementById('custProvince').value.trim(),
    address:  document.getElementById('custAddress').value.trim(),
    gender:   getSelectedGender('custGender'),
  };
  try {
    const res  = await apiFetch(`/api/conversations/${currentSenderId}/customer`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(data),
    });
    const r = await res.json();
    if (r.ok) {
      if (currentCustomer) currentCustomer.gender = data.gender || null;
      showToast('تم حفظ بيانات الزبون', 'success');
      loadConversations(false);
    } else {
      showToast('فشل الحفظ', 'danger');
    }
  } catch (e) { showToast('خطأ: ' + e.message, 'danger'); }
}

async function setCustomerGenderQuick(gender) {
  if (!currentSenderId) return false;
  try {
    const res  = await apiFetch(`/api/conversations/${currentSenderId}/gender`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ gender: gender || '' }),
    });
    const r = await res.json();
    if (r.ok && currentCustomer) currentCustomer.gender = r.gender || null;
    setCustomerGenderUI(r.gender || '');
    return true;
  } catch (e) {
    return false;
  }
}

// ══ Products ═══════════════════════════════════════════════════════════════
async function loadProducts(storeId = 'default') {
  const version = ++productRequestVersion;
  try {
    const res  = await apiFetch(`/api/products?store_id=${encodeURIComponent(storeId || 'default')}`);
    const data = await res.json();
    if (version !== productRequestVersion) return;
    allProducts = data.products || [];
    const opts = allProducts.map(p =>
      `<option value="${esc(p.product_id)}">${esc(p.product_name)} — ${esc(p.price)} (${esc(p.stock)})</option>`
    ).join('');
    document.getElementById('productSelect').innerHTML  = '<option value="">— اختر منتجاً —</option>' + opts;
    renderChatProductCard();

  } catch (e) {}
}

let _isLinking = false;
async function linkProduct() {
  if (_isLinking || !currentSenderId) return;
  const productIds = selectedValues(document.getElementById('productSelect'));
  if (!productIds.length) { showToast('اختر منتجاً واحداً على الأقل', 'warning'); return; }
  _isLinking = true;
  const linkBtn = document.querySelector('button[onclick="linkProduct()"]');
  const original = linkBtn ? linkBtn.innerHTML : '';
  if (linkBtn) {
    linkBtn.disabled = true;
    linkBtn.innerHTML = '<span class="spinner-border spinner-border-sm" style="width:14px;height:14px;"></span>';
  }
  try {
    const res  = await apiFetch(`/api/conversations/${currentSenderId}/link_product`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ product_ids: productIds, silent: true }),
    });
    const data = await res.json();
    if (data.ok) {
      showToast('تم ربط المنتج بدون إرسال أي تفاصيل للزبون', 'success');
      await loadMessages(currentSenderId);
      const conv = allConversations.find(c => c.sender_id === currentSenderId);
      if (conv) {
         let pIds = conv.product_ids ? conv.product_ids.split('||') : [];
         let pNames = conv.product_names ? conv.product_names.split('||') : [];
         for (const pid of productIds) {
             if (!pIds.includes(pid)) {
                 const p = allProducts.find(x => x.product_id === pid);
                 if (p) {
                     pIds.push(pid);
                     pNames.push(p.product_name);
                 }
             }
         }
         conv.product_ids = pIds.join('||');
         conv.product_names = pNames.join('||');
      }
      await refreshLinkedProductSync();
    } else showToast('فشل ربط المنتج', 'danger');
  } catch (e) { showToast('خطأ: ' + e.message, 'danger'); }
  finally {
    _isLinking = false;
    if (linkBtn) { linkBtn.disabled = false; linkBtn.innerHTML = original; }
  }
}

let _isSendingProductDetails = false;
async function sendProductDetails() {
  if (!currentSenderId || _isSendingProductDetails) return;
  if (_isSending) { showToast('انتظر اكتمال الإرسال الحالي', 'warning'); return; }
  const senderId = currentSenderId;
  const productIds = selectedValues(document.getElementById('productSelect'));
  if (!productIds.length) { showToast('اختر منتجاً واحداً على الأقل', 'warning'); return; }
  const images = [...new Set(productIds.flatMap(pid => {
    const product = allProducts.find(p => p.product_id === pid);
    return product ? productImageList(product) : [];
  }))];
  if (!images.length) { showToast('لا توجد صور للمنتجات المختارة', 'warning'); return; }
  _isSendingProductDetails = true;
  try {
    for (const url of images) {
      if (currentSenderId !== senderId) {
        showToast('توقف إرسال الصور لأن المحادثة تغيرت', 'warning');
        break;
      }
      // An explicit empty string prevents attaching the composer draft.
      if (!await sendMessage('', url)) break;
    }
  } finally { _isSendingProductDetails = false; }
}

// ══ AI Instructions ════════════════════════════════════════════════════════
async function loadCustomerInstructions(senderId) {
  try {
    const res  = await apiFetch(`/api/conversations/${senderId}/instructions`);
    const data = await res.json();
    document.getElementById('aiInstructions').value  = data.instructions  || '';
    document.getElementById('applyToAll').checked    = data.apply_to_all || false;
  } catch (e) {}
}

async function saveInstructions() {
  if (!currentSenderId) return;
  const body = {
    instructions:  document.getElementById('aiInstructions').value.trim(),
    apply_to_all:  document.getElementById('applyToAll').checked,
  };
  try {
    const res  = await apiFetch(`/api/conversations/${currentSenderId}/save_instructions`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body),
    });
    const data = await res.json();
    if (data.ok) showToast('تم حفظ التعليمات', 'success');
    else showToast('فشل الحفظ', 'danger');
  } catch (e) { showToast('خطأ: ' + e.message, 'danger'); }
}

// ══ Stats ══════════════════════════════════════════════════════════════════
async function loadStats() {
  statsRequest?.abort();
  const controller = new AbortController();
  statsRequest = controller;
  try {
    const period = document.getElementById('dashboardStatsPeriod')?.value || '24h';
    const storeSelect = document.getElementById('dashboardStatsStore');
    const storeId = storeSelect?.value || 'all';
    const params = new URLSearchParams({period});
    if (storeId !== 'all') params.set('store_id', storeId);
    const res  = await apiFetch(`/api/dashboard_stats?${params}`, {signal: controller.signal});
    if (!res.ok) throw new Error('تعذر تحميل الإحصائيات');
    const data = await res.json();
    if (statsRequest !== controller) return;
    document.getElementById('statPending').textContent  = `${data.pending_reviews  || 0} مراجعة`;
    const questionsCount=document.getElementById('productQuestionsCount');
    if(questionsCount)questionsCount.textContent=data.product_questions_pending?String(data.product_questions_pending):'';
    const questionsLink=document.getElementById('productQuestionsLink');
    if(questionsLink)questionsLink.href='/product-questions?store_id='+encodeURIComponent(storeId==='all'?'default':storeId);
    document.getElementById('statOrders').textContent   = `${data.orders_today    || 0} طلب`;
    document.getElementById('statMessages').textContent = `${data.messages_today  || 0} رسالة`;
    setText('overviewOrders', fmtNumber(data.orders_today || 0));
    setText('overviewWaiting', fmtNumber(data.unanswered_conversations || 0));
    setText('statTotalMessages', fmtNumber(data.people_total || data.total_conversations || 0));
    setText('statTotalOrders', fmtNumber(data.orders_total || 0));
    setText('statBookedPeople', fmtNumber(data.booked_people || 0));
    setText('statConversion', `${Number(data.message_to_order_conversion || 0).toFixed(1)}%`);
    setText('statConversionSource', data.booking_source_label || 'الحجوزات المحلية');
    setText('statIncoming', fmtNumber(data.incoming_messages || 0));
    setText('statOutgoing', fmtNumber(data.outgoing_messages || 0));
    setText('statPendingReviews', fmtNumber(data.pending_reviews || 0));
    setText('statGoalGap', data.people_total ? (data.goal_gap ? `باقي ${fmtNumber(data.goal_gap)} حجز` : 'تحقق الهدف ✦') : 'بانتظار أول مراسل');
    const progress = document.getElementById('statGoalProgress');
    if (progress) progress.value = Math.min(30, Number(data.message_to_order_conversion || 0));
    const storeName = storeSelect?.selectedOptions[0]?.textContent || 'كل المتاجر';
    const periodName = document.getElementById('dashboardStatsPeriod')?.selectedOptions[0]?.textContent || 'آخر 24 ساعة';
    setText('statsScope', `${storeName} · ${periodName} · التوقيت بغداد`);
    const top = (data.top_products || [])[0];
    setText('statTopProduct', top ? `${top.product_name || top.product_id} (${top.orders})` : 'لا يوجد');
    renderTopProducts(data.top_products || []);
    // Statistics may cover all stores; they never control a selected store.
  } catch (e) {
    if (e.name !== 'AbortError') { setText('statsScope', 'تعذر تحديث الإحصائيات. حاول مرة ثانية.'); setText('overviewOrders', '—'); setText('overviewWaiting', '—'); }
  } finally {
    if (statsRequest === controller) statsRequest = null;
  }
}

async function openStatsModal() {
  await loadStats();
  new bootstrap.Modal(document.getElementById('statsModal')).show();
}

function setText(id, value) {
  const el = document.getElementById(id);
  if (el) el.textContent = value;
}

function fmtNumber(value) {
  return Number(value || 0).toLocaleString('ar-IQ');
}

function renderTopProducts(products) {
  const el = document.getElementById('topProductsList');
  if (!el) return;
  if (!products.length) {
    el.innerHTML = '<div class="small" style="color:var(--text-muted)">لا توجد طلبات بعد</div>';
    return;
  }
  el.innerHTML = products.slice(0, 5).map((p, idx) => `
    <div class="top-product-row">
      <span>${idx + 1}. ${esc(p.product_name || p.product_id || '-')}</span>
      <strong>${fmtNumber(p.orders || 0)}</strong>
    </div>
  `).join('');
}

function renderAIToggle() {
  renderStoreAIControls();
  renderAskAIButton();
  renderAIActionButtons();
}

function syncActiveStoreAI() {
  const storeId = currentCustomer?.store_id;
  let enabled = Boolean(storeId && storeAIStates.get(storeId) !== false);
  if (enabled && storeId === BARAAH_STORE_ID) {
    const platStates = storePlatformAIStates.get(BARAAH_STORE_ID);
    const plat = String(currentCustomer?.platform || '').trim().toLowerCase();
    if (platStates && Object.prototype.hasOwnProperty.call(platStates, plat)) {
      enabled = Boolean(platStates[plat]);
    }
  }
  globalAIEnabled = enabled;
  renderAIToggle();
  renderConversationAIToggle();
}

async function refreshActiveStoreAI() {
  return refreshStoreAIStates(false);
}

function canControlStoreAI() {
  const person = window.workspacePerson;
  return Boolean(person && (person.owner || person.permissions?.includes('reply') || person.permissions?.includes('settings')));
}

function setStoreAIStatus(message) {
  const node = document.getElementById('storeAIStatus');
  if (node) node.textContent = message;
}

function applyStoreAIStates(stores, revision) {
  storeAICatalog = stores.filter(store => store.active !== false && store.active !== 0);
  for (const store of storeAICatalog) {
    if (!storeAIPending.has(store.store_id) && (storeAIWriteVersions.get(store.store_id) || 0) <= revision) {
      storeAIStates.set(store.store_id, store.ai_enabled !== false && store.ai_enabled !== 0);
      if (store.store_id === BARAAH_STORE_ID && store.platform_ai && typeof store.platform_ai === 'object') {
        storePlatformAIStates.set(BARAAH_STORE_ID, {
          all: Boolean(store.platform_ai.all),
          facebook: Boolean(store.platform_ai.facebook),
          instagram: Boolean(store.platform_ai.instagram),
          tiktok: Boolean(store.platform_ai.tiktok),
        });
      }
    }
  }
  renderStoreAIControls();
  setStoreAIStatus(storeAICatalog.length ? (canControlStoreAI() ? 'كل مفتاح يتحكم بمتجره فقط.' : 'عرض الحالات فقط؛ التحكم غير متاح لحسابك.') : 'لا توجد متاجر فعّالة.');
}

function renderStoreAIControls() {
  const list = document.getElementById('storeAIList');
  if (!list) return;
  const ids = new Set(storeAICatalog.map(store => store.store_id));
  for (const row of [...list.children]) if (!ids.has(row.dataset.storeId)) row.remove();
  for (const store of storeAICatalog) {
    const isBaraah = store.store_id === BARAAH_STORE_ID;
    let row = [...list.children].find(node => node.dataset.storeId === store.store_id);
    if (!row) {
      row = document.createElement('div'); row.className = 'store-ai-row' + (isBaraah ? ' has-platforms' : ''); row.dataset.storeId = store.store_id;
      const head = isBaraah ? document.createElement('div') : row;
      if (isBaraah) head.className = 'store-ai-row-head';
      const info = document.createElement('div'); info.className = 'store-ai-info';
      const name = document.createElement('strong'); name.className = 'store-ai-name';
      const status = document.createElement('span'); status.className = 'store-ai-state';
      info.append(name, status);
      const button = document.createElement('button'); button.type = 'button'; button.className = 'store-ai-switch'; button.setAttribute('role', 'switch');
      button.addEventListener('click', () => toggleStoreAI(store.store_id));
      const thumb = document.createElement('span'); thumb.setAttribute('aria-hidden', 'true'); button.append(thumb);
      head.append(info, button);
      if (isBaraah) {
        row.append(head);
        const grid = document.createElement('div');
        grid.className = 'store-ai-platforms';
        grid.setAttribute('role', 'group');
        grid.setAttribute('aria-label', 'منصات عالم البراءة');
        for (const item of BARAAH_PLATFORM_CONTROLS) {
          const pBtn = document.createElement('button');
          pBtn.type = 'button';
          pBtn.className = 'store-ai-platform-btn';
          pBtn.dataset.platform = item.key;
          pBtn.addEventListener('click', () => toggleStorePlatformAI(store.store_id, item.key));
          const lbl = document.createElement('span');
          lbl.className = 'store-ai-platform-label';
          const ico = document.createElement('i');
          ico.className = `bi ${item.icon}`;
          ico.setAttribute('aria-hidden', 'true');
          const txt = document.createElement('span');
          txt.textContent = item.label;
          lbl.append(ico, txt);
          const pill = document.createElement('span');
          pill.className = 'store-ai-platform-pill';
          pBtn.append(lbl, pill);
          grid.append(pBtn);
        }
        row.append(grid);
      }
      list.append(row);
    }
    const enabled = storeAIStates.get(store.store_id) === true;
    const busy = storeAIPending.has(store.store_id);
    row.dataset.state = enabled ? 'on' : 'off';
    row.querySelector('.store-ai-name').textContent = store.name;
    let stateLabel = busy ? 'جارٍ الحفظ…' : enabled ? 'يعمل · الرد التلقائي مفعّل' : 'متوقف · الردود الآلية متوقفة';
    if (isBaraah && !busy) {
      const pStates = storePlatformAIStates.get(BARAAH_STORE_ID);
      if (pStates) {
        const activeNames = BARAAH_PLATFORM_CONTROLS
          .filter(c => c.key !== 'all' && pStates[c.key])
          .map(c => c.label);
        if (activeNames.length === 3) stateLabel = 'يعمل · كل الحسابات مفعّلة (3/3)';
        else if (activeNames.length === 0) stateLabel = 'متوقف · كل الحسابات متوقفة';
        else stateLabel = `يعمل جزئياً · ${activeNames.join('، ')}`;
      }
    }
    row.querySelector('.store-ai-state').textContent = stateLabel;
    const button = row.querySelector('.store-ai-switch');
    button.disabled = busy || !canControlStoreAI() || !storeAIStates.has(store.store_id);
    button.setAttribute('aria-checked', String(enabled)); button.setAttribute('aria-busy', String(busy));
    button.setAttribute('aria-label', 'الذكاء الاصطناعي لمتجر ' + store.name);
    button.title = canControlStoreAI() ? (enabled ? 'إيقاف' : 'تشغيل') + ' الذكاء الاصطناعي في ' + store.name : 'التحكم غير متاح لحسابك';
    if (isBaraah) {
      const pStates = storePlatformAIStates.get(BARAAH_STORE_ID) || {
        all: enabled, facebook: enabled, instagram: enabled, tiktok: enabled,
      };
      for (const item of BARAAH_PLATFORM_CONTROLS) {
        const pBtn = row.querySelector(`.store-ai-platform-btn[data-platform="${item.key}"]`);
        if (!pBtn) continue;
        const pOn = Boolean(pStates[item.key]);
        const pBusy = busy || storePlatformAIPending.has(`${store.store_id}:${item.key}`);
        pBtn.disabled = pBusy || !canControlStoreAI() || !storeAIStates.has(store.store_id);
        pBtn.setAttribute('aria-pressed', String(pOn));
        pBtn.setAttribute('aria-busy', String(pBusy));
        pBtn.title = canControlStoreAI()
          ? (pOn ? 'إيقاف البوت في ' : 'تشغيل البوت في ') + item.label
          : 'التحكم غير متاح لحسابك';
        const pill = pBtn.querySelector('.store-ai-platform-pill');
        if (pill) pill.textContent = pBusy ? '…' : pOn ? 'يعمل' : 'متوقف';
      }
    }
  }
  list.setAttribute('aria-busy', 'false');
  const count = document.getElementById('storeAIQuickCount');
  if (count) count.textContent = storeAICatalog.length ? `${storeAICatalog.filter(store => storeAIStates.get(store.store_id)).length}/${storeAICatalog.length}` : '—';
}

async function refreshStoreAIStates(notify = true) {
  const revision = storeAIRevision;
  try {
    const response = await apiFetch('/api/stores');
    if (!response.ok) throw new Error('تعذّر تحديث حالة المتاجر');
    const data = await response.json();
    applyStoreAIStates(data.stores || [], revision);
    syncActiveStoreAI();
    return true;
  } catch (error) {
    setStoreAIStatus('تعذّر تحديث الحالات. اضغط تحديث لإعادة المحاولة.');
    if (notify) showToast('تعذّر تحديث حالة المتاجر', 'warning');
    return false;
  }
}

function openStoreAIControls() {
  if (!document.getElementById('dashboardDrawer')?.classList.contains('open')) toggleDashboardDrawer();
  document.getElementById('storeAIControls')?.focus({preventScroll: true});
  refreshStoreAIStates(false);
}

async function toggleStoreAI(storeId) {
  if (!canControlStoreAI() || storeAIPending.has(storeId) || !storeAIStates.has(storeId)) return;
  const next = !storeAIStates.get(storeId);
  storeAIPending.add(storeId); storeAIWriteVersions.set(storeId, ++storeAIRevision);
  renderStoreAIControls();
  try {
    const response = await apiFetch(`/api/stores/${encodeURIComponent(storeId)}/ai`, {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({enabled: next}),
    });
    const data = await response.json();
    if (!response.ok || !data.ok || typeof data.ai_enabled !== 'boolean') throw new Error(data.error || 'تعذّر حفظ الحالة');
    storeAIStates.set(storeId, data.ai_enabled);
    if (storeId === BARAAH_STORE_ID && data.platform_ai && typeof data.platform_ai === 'object') {
      storePlatformAIStates.set(BARAAH_STORE_ID, {
        all: Boolean(data.platform_ai.all),
        facebook: Boolean(data.platform_ai.facebook),
        instagram: Boolean(data.platform_ai.instagram),
        tiktok: Boolean(data.platform_ai.tiktok),
      });
    }
    const name = storeAICatalog.find(store => store.store_id === storeId)?.name || 'المتجر';
    showToast((data.ai_enabled ? 'تم تشغيل الذكاء الاصطناعي في ' : 'تم إيقاف الذكاء الاصطناعي في ') + name, data.ai_enabled ? 'success' : 'warning');
  } catch (error) {
    showToast(error.message || 'تعذّر حفظ الحالة، أعد المحاولة', 'danger');
  } finally {
    storeAIPending.delete(storeId); storeAIWriteVersions.set(storeId, ++storeAIRevision);
    syncActiveStoreAI();
    refreshStoreAIStates(false);
  }
}

async function toggleStorePlatformAI(storeId, platformKey) {
  if (storeId !== BARAAH_STORE_ID) return;
  const pendingKey = `${storeId}:${platformKey}`;
  if (!canControlStoreAI() || storeAIPending.has(storeId) || storePlatformAIPending.has(pendingKey)) return;
  const currentStates = storePlatformAIStates.get(BARAAH_STORE_ID) || {
    all: storeAIStates.get(BARAAH_STORE_ID) !== false,
    facebook: storeAIStates.get(BARAAH_STORE_ID) !== false,
    instagram: storeAIStates.get(BARAAH_STORE_ID) !== false,
    tiktok: storeAIStates.get(BARAAH_STORE_ID) !== false,
  };
  const next = !Boolean(currentStates[platformKey]);
  storeAIPending.add(storeId);
  storePlatformAIPending.add(pendingKey);
  storeAIWriteVersions.set(storeId, ++storeAIRevision);
  renderStoreAIControls();
  try {
    const response = await apiFetch(`/api/stores/${encodeURIComponent(storeId)}/ai`, {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({platform: platformKey, enabled: next}),
    });
    const data = await response.json();
    if (!response.ok || !data.ok || !data.platform_ai) throw new Error(data.error || 'تعذّر حفظ الحالة');
    storeAIStates.set(storeId, Boolean(data.ai_enabled));
    storePlatformAIStates.set(BARAAH_STORE_ID, {
      all: Boolean(data.platform_ai.all),
      facebook: Boolean(data.platform_ai.facebook),
      instagram: Boolean(data.platform_ai.instagram),
      tiktok: Boolean(data.platform_ai.tiktok),
    });
    const label = BARAAH_PLATFORM_CONTROLS.find(c => c.key === platformKey)?.label || platformKey;
    showToast(
      (next ? 'تم تشغيل البوت في ' : 'تم إيقاف البوت في ') + `${label} (عالم البراءة)`,
      next ? 'success' : 'warning',
    );
  } catch (error) {
    showToast(error.message || 'تعذّر حفظ الحالة، أعد المحاولة', 'danger');
  } finally {
    storeAIPending.delete(storeId);
    storePlatformAIPending.delete(pendingKey);
    storeAIWriteVersions.set(storeId, ++storeAIRevision);
    syncActiveStoreAI();
    refreshStoreAIStates(false);
  }
}

function renderConversationAIToggle() {
  const btn = document.getElementById('conversationAiBtn');
  const txt = document.getElementById('conversationAiText');
  if (!btn || !txt) return;
  btn.disabled = !globalAIEnabled || conversationAIWritePending.has(currentSenderId);
  btn.classList.toggle('btn-warning', !currentConversationAIEnabled);
  btn.classList.toggle('btn-outline-warning', currentConversationAIEnabled);
  txt.textContent = !globalAIEnabled ? 'صوف متوقف في المتجر' : currentConversationAIEnabled ? 'صوف يساعدك بالرد' : 'المحادثة بيد الموظف';
  const hint=document.getElementById('conversationAiHint'),state=document.getElementById('conversationAiState');
  if(hint)hint.textContent=!globalAIEnabled?'التشغيل من مفتاح المتجر':currentConversationAIEnabled?'يتابع السياق · اضغط لإيقافه هنا':'اضغط لتسليم المحادثة إلى صوف';
  if(state)state.textContent=canUseAI()?'فعّال':'متوقف';
  btn.classList.toggle('is-paused', !canUseAI());
  btn.title = !globalAIEnabled ? 'شغّل AI لهذا المتجر أولاً' : currentConversationAIEnabled
    ? 'إيقاف AI في هذه المحادثة فقط'
    : 'تسليم هذه المحادثة إلى AI';
  renderAskAIButton();
  renderAIActionButtons();
}

function canUseAI() {
  return Boolean(currentSenderId && globalAIEnabled && currentConversationAIEnabled);
}

function renderAskAIButton() {
  const btn = document.getElementById('askAIBtn');
  if (!btn) return;
  if (_isAskingAI) {
    btn.disabled = true;
    btn.innerHTML = '<div class="spinner-border spinner-border-sm text-white" style="width:14px;height:14px;"></div>';
    return;
  }
  const enabled = canUseAI() && !_isSending;
  btn.disabled = !enabled;
  btn.classList.toggle('disabled', !enabled);
  btn.classList.toggle('btn-secondary', !enabled);
  btn.classList.toggle('btn-info', enabled);
  btn.title = enabled
    ? 'تحليل المحادثة وآخر رسالة وصياغة رد جاهز'
    : (!globalAIEnabled ? 'AI متوقف من الزر الرئيسي' : 'AI متوقف في هذه المحادثة');
  btn.innerHTML = '<i class="bi bi-stars"></i><span>صياغة رد</span>';
}

function renderAIActionButtons() {
  const enabled = canUseAI() && !_isSending && !_isAskingAI;
  const resolveBtn = document.getElementById('resolveAIBtn');
  if (resolveBtn) {
    resolveBtn.disabled = !enabled;
    resolveBtn.classList.toggle('disabled', !enabled);
    resolveBtn.title = enabled
      ? 'حل المشكلة بالـ AI'
      : (!globalAIEnabled ? 'AI متوقف من الزر الرئيسي' : 'AI متوقف في هذه المحادثة');
  }
  const improveBtn = document.getElementById('improveBtn');
  if (improveBtn) {
    improveBtn.disabled = _isSending || _isImproving;
    improveBtn.title = 'تحسين الرسالة (يعمل دائماً، حتى لو AI متوقف)';
  }
}

async function toggleGlobalAI() {
  openStoreAIControls();
}

async function toggleConversationAI() {
  if (!currentSenderId) { showToast('اختر محادثة أولاً', 'warning'); return; }
  const senderId = currentSenderId;
  if (conversationAIWritePending.has(senderId)) return;
  const version = (conversationAIWriteVersions.get(senderId) || 0) + 1;
  conversationAIWriteVersions.set(senderId, version);
  const next = !currentConversationAIEnabled;
  conversationAIWritePending.add(senderId);
  renderConversationAIToggle();
  try {
    const res = await apiFetch(`/api/conversations/${encodeURIComponent(senderId)}/ai`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ enabled: next }),
    });
    const data = await res.clone().json();
    if (!res.ok || !data.ok) throw new Error(data.error || 'تعذر تغيير حالة AI');
    applyInboxAttention(senderId, data);
    conversationAIWritePending.delete(senderId);
    renderConversationAIToggle();
    if (data.job_id) {
      const result = await waitForAIJob(res, senderId);
      if (conversationAIWriteVersions.get(senderId) !== version) return;
      if ('ai_enabled' in result || result.attention) applyInboxAttention(senderId, result);
      if (senderId !== currentSenderId) return;
      if (result.error) showToast(result.error, 'warning');
      else if (result.auto_reply?.sent) { showToast('تم تشغيل AI وإرسال الرد', 'success'); loadMessages(senderId); }
      else showToast(result.ai_enabled ? 'AI يعمل في هذه المحادثة' : 'AI متوقف في هذه المحادثة', 'info');
    } else if (senderId === currentSenderId) {
      showToast(next ? 'تم تشغيل AI في هذه المحادثة' : 'تم إيقاف AI في هذه المحادثة فقط', next ? 'success' : 'warning');
    }
  } catch (e) { showToast('خطأ: ' + e.message, 'danger'); }
  finally { conversationAIWritePending.delete(senderId); renderConversationAIToggle(); }
}

// ══ Quick Actions ══════════════════════════════════════════════════════════
let manualOrderRowId = 0;
let manualOrderSender = null;
let manualOrderSubmitting = false;
let manualOrderCreatedId = null;
function addManualOrderItem() {
  const container = document.getElementById('manualOrderItems');
  const id = ++manualOrderRowId;
  const row = document.createElement('div');
  row.className = 'manual-order-item border rounded p-3 mb-2';
  row.innerHTML = `<div class="row g-2">
    <div class="col-12"><label for="manual-product-${id}" class="form-label small">المنتج</label>
      <select id="manual-product-${id}" class="form-select" data-field="product_id"><option value="">اختر المنتج</option>${allProducts.map(p => `<option value="${esc(p.product_id)}">${esc(p.product_name)}</option>`).join('')}</select></div>
    <div class="col-12"><label for="manual-name-${id}" class="form-label small">اسم القطعة — يمكن كتابته بحرية</label><input id="manual-name-${id}" class="form-control" data-field="product_name"></div>
    <div class="col-12" data-variant-picker hidden><label for="manual-variant-${id}" class="form-label small">اللون والقياس المتوفران</label><select id="manual-variant-${id}" class="form-select"></select></div>
    <div class="col-4"><label for="manual-quantity-${id}" class="form-label small">العدد</label><input id="manual-quantity-${id}" class="form-control" data-field="quantity" type="number" min="1" step="1" value="1"></div>
    <div class="col-4"><label for="manual-size-${id}" class="form-label small">القياس</label><input id="manual-size-${id}" class="form-control" data-field="size"></div>
    <div class="col-4"><label for="manual-color-${id}" class="form-label small">اللون</label><input id="manual-color-${id}" class="form-control" data-field="color"></div>
    <div class="col-6"><label for="manual-weight-${id}" class="form-label small">الوزن — اختياري</label><input id="manual-weight-${id}" class="form-control" data-field="weight"></div>
    <div class="col-6"><label for="manual-price-${id}" class="form-label small">سعر القطعة بالدينار — اختياري</label><input id="manual-price-${id}" class="form-control" data-field="unit_price" type="number" min="0" step="1" placeholder="سعر الكتالوج أو سعر يدوي"></div>
    <div class="col-12 text-end"><button class="btn btn-outline-danger btn-sm" type="button" data-remove>حذف القطعة</button></div>
  </div>`;
  const variants = row.querySelector('[data-variant-picker] select');
  const size = row.querySelector('[data-field="size"]');
  const color = row.querySelector('[data-field="color"]');
  const count = row.querySelector('[data-field="quantity"]');
  let inStock = [];
  row.querySelector('[data-field="product_id"]').addEventListener('change', event => {
    const product = allProducts.find(p => p.product_id === event.target.value);
    row.querySelector('[data-field="product_name"]').value = product?.product_name || '';
    inStock = product?.variant_stock || [];
    variants.parentElement.hidden = !product?.tracks_variants;
    variants.replaceChildren(new Option(inStock.length ? 'اختر تركيبة' : 'لا توجد كمية متوفرة', ''));
    for (const [index, option] of inStock.entries()) {
      variants.add(new Option([option.color, option.size, `متبقي ${option.quantity}`].filter(Boolean).join(' · '), index));
    }
    size.value = ''; color.value = ''; count.removeAttribute('max');
    color.readOnly = size.readOnly = Boolean(product?.tracks_variants);
  });
  variants.addEventListener('change', () => {
    const variant = variants.value === '' ? null : inStock[Number(variants.value)];
    color.value = variant?.color || '';
    size.value = variant?.size === 'حسب الوزن' ? '' : variant?.size || '';
    if (variant) {
      count.max = variant.quantity;
      size.readOnly = variant.size !== 'حسب الوزن';
    } else {
      size.readOnly = true;
      count.removeAttribute('max');
    }
  });
  row.querySelector('[data-remove]').addEventListener('click', () => {
    if (container.children.length > 1) row.remove();
    else showToast('أضف قطعة واحدة على الأقل', 'warning');
  });
  container.appendChild(row);
}

async function openOrderModal() {
  if (!currentSenderId) { showToast('اختر محادثة أولاً', 'warning'); return; }
  const sender = currentSenderId;
  await loadProducts(currentCustomer?.store_id || 'default');
  if (currentSenderId !== sender) return;
  manualOrderSender = sender;
  manualOrderCreatedId = null;
  document.getElementById('submitManualOrderBtn').textContent = 'تثبيت الطلب';
  for (const [id, key] of [['orderPhone','phone'],['orderProvince','province'],['orderAddress','address']]) {
    document.getElementById(id).value = currentCustomer?.[key] || '';
  }
  document.getElementById('orderPaid').checked = false;
  document.getElementById('orderNotes').value = '';
  document.getElementById('manualOrderItems').innerHTML = '';
  addManualOrderItem();
  bootstrap.Modal.getOrCreateInstance(document.getElementById('orderModal')).show();
}

async function submitOrder() {
  if (!manualOrderSender || manualOrderSubmitting) return;
  if (manualOrderSender !== currentSenderId) { showToast('تغيرت المحادثة؛ افتح نافذة الطلب مجدداً', 'warning'); return; }
  const items = [...document.querySelectorAll('#manualOrderItems .manual-order-item')].map(row => {
    const item = Object.fromEntries([...row.querySelectorAll('[data-field]')].map(el => [el.dataset.field, el.value.trim()]));
    item.quantity = Number(item.quantity);
    return item;
  });
  if (!items.length || items.some(i => (!i.product_id && !i.product_name) || !Number.isInteger(i.quantity) || i.quantity < 1)) {
    showToast('اكتب اسم القطعة أو اخترها وحدد العدد', 'warning'); return;
  }
  const data = {
    customer_name: currentCustomer?.name || '',
    phone: document.getElementById('orderPhone').value,
    province: document.getElementById('orderProvince').value,
    address: document.getElementById('orderAddress').value,
    items,
    is_paid: document.getElementById('orderPaid').checked,
    notes: document.getElementById('orderNotes').value,
  };
  manualOrderSubmitting = true;
  const button = document.getElementById('submitManualOrderBtn');
  button.disabled = true;
  try {
    const endpoint = manualOrderCreatedId ? `/api/orders/${manualOrderCreatedId}/resend_confirmation?store_id=${encodeURIComponent(currentCustomer?.store_id || 'default')}`
      : `/api/conversations/${manualOrderSender}/create_order`;
    const res = await apiFetch(endpoint, {
      method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify(data),
    });
    const r = await res.json();
    if (r.ok) {
      if (r.confirmation_sent === false) {
        manualOrderCreatedId = r.order_id || r.existing_order_id;
        button.textContent = 'إعادة إرسال تأكيد الطلب';
        showToast('الطلب محفوظ، لكن تأكيده لم يُرسل للزبون. أعد إرسال التأكيد من الزر، دون تكرار الحجز.', 'warning');
        return;
      }
      if (r.duplicate) showToast(r.message || 'هذا الطلب مثبت مسبقاً', 'warning');
      else if (r.price_pending) showToast('تم حفظ الحجز؛ أكمل سعر القطعة قبل إرساله إلى شركة التوصيل.', 'warning');
      else if (r.telegram_sent === false) showToast(r.telegram_error || 'تم تثبيت الطلب لكن لم يصل إلى تلغرام', 'warning');
      else showToast('تم تثبيت الطلب وإرساله إلى تلغرام وجدولته للإرسال إلى API', 'success');
      bootstrap.Modal.getInstance(document.getElementById('orderModal')).hide();
    } else showToast('فشل تثبيت الطلب: ' + (r.error || ''), 'danger');
  } catch (e) { showToast('خطأ: ' + e.message, 'danger'); }
  finally { manualOrderSubmitting = false; button.disabled = false; }
}

async function sendCatalog() {
  if (!currentSenderId) { showToast('اختر محادثة أولاً', 'warning'); return; }
  try {
    const res = await apiFetch(`/api/conversations/${currentSenderId}/send_catalog`, { method: 'POST' });
    const data = await res.json();
    if (data.ok) {
      showToast(`جاري إرسال ${data.image_count || 0} صورة من الكتالوج بدون نص`, 'success');
      await loadMessages(currentSenderId);
    } else {
      showToast(data.error || 'فشل إرسال الكتالوج', 'danger');
    }
  } catch (e) { showToast('خطأ: ' + e.message, 'danger'); }
}

async function closeReviewWithCompletion(senderId, {confirmCompletion = true} = {}) {
  const path = `/api/conversations/${encodeURIComponent(senderId)}/mark_reviewed`;
  const response = await apiFetch(path, {method:'POST'});
  if (response.status !== 409) return response;
  const data = await response.clone().json();
  if (!confirmCompletion || !data.can_confirm_completion || !data.pending_actions?.length) return response;
  const actions = data.pending_actions.map(action => {
    const label = action.kind === 'cancel' ? 'إلغاء الطلب'
      : action.kind === 'add' ? 'إضافة قطعة ' + action.value : 'تعديل القياس إلى ' + action.value;
    return 'الطلب #' + action.order_id + ': ' + label;
  }).join('\n');
  if (!confirm(`هذه المهام ما زالت معلّقة بالسجل:\n${actions}\n\nهل نفّذتها بالفعل خارج النظام؟ التأكيد يسجل إنجازها ويغلق المراجعة، ولا يرسل تعديلًا أو إلغاءً إلى شركة الطلبات.`)) return null;
  return apiFetch(path, {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({completed_action_ids:data.pending_actions.map(action => action.id)})});
}

function renderReviewCloseButtons() {
  const busy = reviewCloseRequests.has(currentSenderId);
  for (const id of ['markHumanReviewButton', 'hiBtnCloseReview', 'hiBtnCloseImageReview']) {
    const button = document.getElementById(id);
    if (button) { button.disabled = busy || _hiBusy; button.setAttribute('aria-busy', String(busy)); }
  }
}

function applyInboxAttention(senderId, data) {
  inboxMutationRevision++;
  const row = allConversations.find(c => c.sender_id === senderId);
  const patch = {...(data.attention || {})};
  if ('ai_enabled' in data) patch.ai_enabled = data.ai_enabled ? 1 : 0;
  if (row) Object.assign(row, patch);
  if ('pending_reviews_count' in patch) pendingReviewsBySender[senderId] = patch.pending_reviews_count;
  if ('problem_count' in patch) openProblemsBySender[senderId] = patch.problem_count;
  if (currentSenderId === senderId) {
    if (currentCustomer) Object.assign(currentCustomer, patch);
    if ('ai_enabled' in patch) currentConversationAIEnabled = Boolean(patch.ai_enabled);
    renderConversationAIToggle();
    if ('human_attention_count' in patch) {
      if (patch.human_attention_count > 0) showHumanIntervention(); else hideHumanIntervention();
    }
  }
  if (row) {
    const aiFilter = document.getElementById('filterAI')?.value;
    const hidden = currentFilter === 'problems' && !row.human_attention_count
      || currentFilter === 'system_issues' && !row.system_issue_count
      || ['0', '1'].includes(aiFilter) && Number(aiFilter) !== Number(row.ai_enabled);
    if (hidden) allConversations = allConversations.filter(c => c.sender_id !== senderId);
  }
  renderConversations(); // Preserve loaded pages, scroll anchor and the open message history.
}

async function finishHumanReview(senderId, options = {}) {
  if (reviewCloseRequests.has(senderId)) return reviewCloseRequests.get(senderId);
  const operation = (async () => {
    const response = await closeReviewWithCompletion(senderId, options);
    if (!response) return null;
    const data = await response.json();
    if (data.attention) applyInboxAttention(senderId, data);
    if (!response.ok || !data.ok) {
      const held = data.held_order_ids?.map(id => '#' + id).join('، ');
      throw new Error((data.error || 'تعذر إغلاق المراجعة') + (held ? ' — الطلب ' + held : ''));
    }
    return data;
  })();
  reviewCloseRequests.set(senderId, operation);
  renderReviewCloseButtons();
  try { return await operation; }
  finally { reviewCloseRequests.delete(senderId); renderReviewCloseButtons(); }
}

async function markHumanReview() {
  if (!currentSenderId) { showToast('اختر محادثة أولاً', 'warning'); return; }
  const senderId = currentSenderId;
  if (reviewCloseRequests.has(senderId)) return;
  try {
    if (!await finishHumanReview(senderId)) return;
    showToast('تم إغلاق المراجعة', 'success');
  } catch (e) { showToast('خطأ: ' + e.message, 'danger'); }
}

async function deleteConversation() {
  if (!currentSenderId) { showToast('اختر محادثة أولاً', 'warning'); return; }
  const label = currentCustomer?.name || currentSenderId;
  if (!confirm(`حذف محادثة ${label}؟ سيتم حذف الرسائل والمراجعات وربط المنتجات، ولن يتم حذف الطلبات المسجلة.`)) return;
  const senderId = currentSenderId;
  try {
    const res = await apiFetch(`/api/conversations/${encodeURIComponent(senderId)}`, { method: 'DELETE' });
    const data = await res.json().catch(() => ({}));
    if (!res.ok || !data.ok) throw new Error(data.error || 'فشل حذف المحادثة');
    inboxMutationRevision++;
    allConversations = allConversations.filter(c => c.sender_id !== senderId);
    if (messageRequest?.sender === senderId) messageRequest.controller.abort();
    messageCache.delete(senderId);
    delete pendingReviewsBySender[senderId];
    delete openProblemsBySender[senderId];
    const wasSelected = currentSenderId === senderId;
    if (wasSelected) resetConversationView(); else renderConversations();
    composerDrafts.delete(senderId);
    if (wasSelected) {
      document.getElementById('messageInput').value = '';
      const cleanUrl = new URL(location.href);
      cleanUrl.searchParams.delete('sender_id');
      const cleanState = {...(history.state || {})};
      delete cleanState.dashboardConversation;
      history.replaceState(cleanState, '', cleanUrl);
    }
    showToast(data.media_cleanup_pending ? 'تم حذف المحادثة. سيعاد تنظيف المرفقات المتبقية.' : 'تم حذف المحادثة',
      data.media_cleanup_pending ? 'warning' : 'success');
    await loadStats();
  } catch (e) {
    showToast(e.message || 'فشل حذف المحادثة', 'danger');
  }
}

// ══ Helpers ════════════════════════════════════════════════════════════════
function handleKeyDown(e) {
  if (!e.isComposing && e.ctrlKey && e.key === 'Enter') { e.preventDefault(); sendMessage(); }
}

function toggleSection(id) {
  const el = document.getElementById(id);
  el.style.display = el.style.display === 'none' ? '' : 'none';
}

function esc(s) {
  return String(s || '')
    .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
}

function jsString(s) {
  return JSON.stringify(String(s || ''));
}

function messageImageUrl(m) {
  const candidate = String(m.image_url || m.text || '').trim();
  if (/audioclip|\.(?:mp4|mp3|ogg|m4a|aac|wav|webm)(?:[?#]|$)/i.test(candidate)) return '';
  return /\.(?:png|jpe?g|gif|webp)(?:[?#]|$)/i.test(candidate) ? safeMediaUrl(candidate) : '';
}

function productImageList(product) {
  const raw = product?.image_url;
  const list = Array.isArray(raw) ? raw : (raw ? [raw] : []);
  return [...new Set(list.map(x => String(x || '').trim()).filter(Boolean))];
}

function selectedValues(selectEl) {
  return [...(selectEl?.selectedOptions || [])].map(opt => opt.value).filter(Boolean);
}

function splitPipeList(value) {
  return String(value || '').split('||').map(x => x.trim()).filter(Boolean);
}

function customerSourceMeta(c) {
  const parts = [];
  if (c.ad_id) parts.push(`إعلان: ${esc(c.ad_id)}`);
  if (c.ref) parts.push(`Ref: ${esc(c.ref)}`);
  return parts.join(' | ');
}

function unlockAudioOnce() {
  audioUnlocked = true;
  [messageSound, reviewSound, imageSound].forEach(audio => {
    audio.volume = 0.85;
    audio.play().then(() => {
      audio.pause();
      audio.currentTime = 0;
    }).catch(() => {});
  });
}

function playDashboardSound(kind) {
  let audio = messageSound;
  if (kind === 'review') audio = reviewSound;
  else if (kind === 'image') audio = imageSound;
  if (!audio || !audioUnlocked) return;
  try {
    audio.pause();
    audio.currentTime = 0;
    audio.volume = (kind === 'image' || kind === 'review') ? 0.95 : 0.7;
    audio.play().catch(() => {});
  } catch (_) {}
}

function flashConversation(senderId) {
  setTimeout(() => {
    const items = document.querySelectorAll('.customer-item');
    items.forEach(it => {
      if (it.dataset.sender === senderId) {
        it.classList.add('flash-image');
        setTimeout(() => it.classList.remove('flash-image'), 5000);
      }
    });
  }, 30);
}

const BAGHDAD_TZ = 'Asia/Baghdad';

function _normalizeIso(iso) {
  // If the timestamp has no timezone marker, assume legacy UTC and append Z.
  // Matches "+03:00", "-05:30" or trailing "Z".
  if (!iso) return iso;
  return /([zZ]|[+\-]\d{2}:?\d{2})$/.test(iso) ? iso : iso + 'Z';
}

function _baghdadDateString(d) {
  return d.toLocaleDateString('en-CA', { timeZone: BAGHDAD_TZ });
}

function fmtTime(iso) {
  if (!iso) return '';
  try {
    const d = new Date(_normalizeIso(iso)), now = new Date();
    return _baghdadDateString(d) === _baghdadDateString(now)
      ? d.toLocaleTimeString('ar', { hour: '2-digit', minute: '2-digit', timeZone: BAGHDAD_TZ })
      : d.toLocaleDateString('ar', { month: 'short', day: 'numeric', timeZone: BAGHDAD_TZ });
  } catch { return ''; }
}

function fmtDatetime(iso) {
  if (!iso) return '';
  try { return new Date(_normalizeIso(iso)).toLocaleTimeString('ar', { hour: '2-digit', minute: '2-digit', timeZone: BAGHDAD_TZ }); }
  catch { return ''; }
}

function showToast(msg, type = 'info') {
  const icons = { success: 'check-circle-fill', danger: 'exclamation-triangle-fill',
                  warning: 'exclamation-circle-fill', info: 'info-circle-fill' };
  const el = document.createElement('div');
  el.className = `toast align-items-center text-bg-${type} border-0`;
  el.setAttribute('role', 'alert');
  el.innerHTML = `<div class="d-flex"><div class="toast-body">
    <i class="bi bi-${icons[type] || icons.info} me-1"></i>${esc(msg)}
  </div><button type="button" class="btn-close btn-close-white me-2 m-auto" data-bs-dismiss="toast"></button></div>`;
  document.getElementById('toastContainer').appendChild(el);
  const t = new bootstrap.Toast(el, { delay: 4000 });
  t.show();
  el.addEventListener('hidden.bs.toast', () => el.remove());
}


async function unlinkProduct(productId) {
  if (!currentSenderId) return;
  if (!confirm('هل أنت متأكد من إلغاء ربط هذا المنتج؟')) return;
  try {
    const res = await apiFetch(`/api/conversations/${currentSenderId}/unlink_product`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ product_id: productId })
    });
    const data = await res.json();
    if (data.ok) {
      showToast('تم إلغاء ربط المنتج', 'success');
      const conv = allConversations.find(c => c.sender_id === currentSenderId);
      if (conv && conv.product_ids) {
         let pIds = conv.product_ids.split('||');
         let pNames = (conv.product_names || '').split('||');
         const idx = pIds.indexOf(productId);
         if (idx > -1) {
            pIds.splice(idx, 1);
            pNames.splice(idx, 1);
            conv.product_ids = pIds.join('||');
            conv.product_names = pNames.join('||');
         }
      }
      await refreshLinkedProductSync();
    } else {
      showToast('فشل إلغاء الربط', 'danger');
    }
  } catch (e) {
    showToast('خطأ: ' + e.message, 'danger');
  }
}
