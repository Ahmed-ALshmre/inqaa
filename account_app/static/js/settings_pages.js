async function getJSON(path, options = {}) {
  const storeId = new URLSearchParams(location.search).get('store_id') || 'default';
  if (path.startsWith('/api/') && !path.includes('store_id=')) {
    path += `${path.includes('?') ? '&' : '?'}store_id=${encodeURIComponent(storeId)}`;
  }
  const res = await fetch(adminApi(path), {
    headers: { 'Content-Type': 'application/json' },
    ...options
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(data.error || 'فشل الطلب');
  return data;
}

async function initStoreSelector(id) {
  const select = document.getElementById(id);
  if (!select) return;
  const response = await fetch(adminApi('/api/stores'));
  const data = await response.json();
  const selected = new URLSearchParams(location.search).get('store_id') || data.current_store_id || 'default';
  select.innerHTML = (data.stores || []).map(store =>
    `<option value="${adminEsc(store.store_id)}">${adminEsc(store.name)}</option>`
  ).join('');
  select.value = selected;
  select.addEventListener('change', () => {
    const url = new URL(location.href);
    url.searchParams.set('store_id', select.value);
    location.href = url.toString();
  });
}

async function initAISettingsPage() {
  await initStoreSelector('aiStoreSelect');
  const data = await getJSON('/api/settings/ai');
  
  const aiEnabledEl = document.getElementById('aiEnabled');
  if (aiEnabledEl) aiEnabledEl.checked = !!data.ai_enabled;
  
  const checkerStateEl = document.getElementById('checkerState');
  if (checkerStateEl) checkerStateEl.textContent = data.checker_enabled ? data.checker_model : 'متوقف';
  
  const openrouterStateEl = document.getElementById('openrouterState');
  if (openrouterStateEl) openrouterStateEl.textContent = data.openrouter_key_present ? 'موجود' : 'غير مضبوط';
  
  const mainModelEl = document.getElementById('mainModelInput');
  if (mainModelEl) mainModelEl.value = data.main_model || '';
  document.getElementById('visionEnabled').checked = !!data.vision_enabled;
  document.getElementById('catalogMatchEnabled').checked = !!data.catalog_match_enabled;
  document.getElementById('checkerEnabled').checked = !!data.checker_enabled;
  document.getElementById('visionModelInput').value = data.vision_model || '';
  document.getElementById('catalogMatchModelInput').value = data.catalog_match_model || '';
  document.getElementById('checkerModelInput').value = data.checker_model || '';
  document.getElementById('improveModelInput').value = data.improve_model || '';
  document.getElementById('mainTemperatureInput').value = data.main_temperature ?? 0.7;
  document.getElementById('mainMaxTokensInput').value = data.main_max_tokens ?? 800;
  
  const formEl = document.getElementById('aiSettingsForm');
  if (formEl) {
    formEl.addEventListener('submit', async (event) => {
      event.preventDefault();
      try {
        await getJSON('/api/settings/ai', {
          method: 'POST',
          body: JSON.stringify({
            enabled: document.getElementById('aiEnabled').checked,
            main_model: document.getElementById('mainModelInput').value.trim(),
            vision_enabled: document.getElementById('visionEnabled').checked,
            catalog_match_enabled: document.getElementById('catalogMatchEnabled').checked,
            checker_enabled: document.getElementById('checkerEnabled').checked,
            vision_model: document.getElementById('visionModelInput').value.trim(),
            catalog_match_model: document.getElementById('catalogMatchModelInput').value.trim(),
            checker_model: document.getElementById('checkerModelInput').value.trim(),
            improve_model: document.getElementById('improveModelInput').value.trim(),
            main_temperature: Number(document.getElementById('mainTemperatureInput').value),
            main_max_tokens: Number(document.getElementById('mainMaxTokensInput').value)
          })
        });
        setAdminStatus('aiSettingsStatus', 'تم الحفظ');
      } catch (err) {
        setAdminStatus('aiSettingsStatus', err.message, false);
      }
    });
  }
}

async function initAutoProductPage() {
  await initStoreSelector('autoProductStoreSelect');
  const [settings, productsData] = await Promise.all([
    getJSON('/api/settings/auto_product'),
    getJSON('/api/products')
  ]);
  const select = document.getElementById('autoProductSelect');
  const products = productsData.products || [];
  select.innerHTML = '<option value="">بدون منتج</option>' + products.map((p) =>
    `<option value="${adminEsc(p.product_id)}">${adminEsc(p.product_name || p.product_id)} (${adminEsc(p.product_id)})</option>`
  ).join('');
  document.getElementById('autoProductEnabled').checked = !!settings.auto_product_enabled;
  document.getElementById('autoProductSendImage').checked = !!settings.auto_product_send_image;
  select.value = settings.auto_product_id || '';
  renderSelectedAutoProduct(settings.product);
  select.addEventListener('change', () => {
    const selected = products.find((p) => p.product_id === select.value);
    renderSelectedAutoProduct(selected);
  });
  document.getElementById('autoProductForm').addEventListener('submit', async (event) => {
    event.preventDefault();
    try {
      const saved = await getJSON('/api/settings/auto_product', {
        method: 'POST',
        body: JSON.stringify({
          enabled: document.getElementById('autoProductEnabled').checked,
          product_id: select.value,
          send_image: document.getElementById('autoProductSendImage').checked
        })
      });
      renderSelectedAutoProduct(saved.product);
      setAdminStatus('autoProductStatus', 'تم الحفظ');
    } catch (err) {
      setAdminStatus('autoProductStatus', err.message, false);
    }
  });
}

function renderSelectedAutoProduct(product) {
  const el = document.getElementById('autoProductCurrent');
  if (!el) return;
  if (!product) {
    el.textContent = 'لا يوجد منتج محدد.';
    return;
  }
  el.innerHTML = `
    <strong>${adminEsc(product.product_name || product.product_id)}</strong>
    <span>${adminEsc(product.price || 'بدون سعر')} · ${adminEsc(product.stock || 'بدون حالة')}</span>
  `;
}

async function initChannelsPage() {
  const data = await getJSON('/api/settings/overview');
  const ch = data.channels || {};
  document.getElementById('channelsGrid').innerHTML = [
    ['Chatwoot API', ch.chatwoot_key_present ? 'مضبوط' : 'غير مضبوط'],
    ['Chatwoot URL', ch.chatwoot_api_url || '-'],
    ['Webhook', ch.chatwoot_webhook_url || '-'],
    ['توقيع Webhook', ch.chatwoot_webhook_secret_present ? 'مضبوط' : 'غير مضبوط'],
    ['Telegram Bot', ch.telegram_bot_present ? 'موجود' : 'غير مضبوط'],
    ['Telegram Chat', ch.telegram_chat_present ? 'موجود' : 'غير مضبوط'],
    ['Orders Chat', ch.telegram_orders_chat_present ? 'موجود' : 'غير مضبوط'],
    ['Problems Chat', ch.telegram_problems_chat_present ? 'موجود' : 'غير مضبوط'],
    ['Public URL', ch.public_url || '-'],
    ['Human Reply Webhook', ch.human_reply_webhook_url || '-']
  ].map(([label, value]) => `<div><small>${adminEsc(label)}</small><strong>${adminEsc(value)}</strong></div>`).join('');
}

async function initStoreSettingsPage() {
  await initStoreSelector('storeSettingsStoreSelect');
  const data = await getJSON('/api/settings/store');
  document.getElementById('storeName').value = data.name || '';
  document.getElementById('storePhone').value = data.phone || '';
  document.getElementById('storeDescription').value = data.description || '';
  document.getElementById('deliveryPolicy').value = data.delivery_policy || '';
  document.getElementById('storeProvinces').value = data.provinces || '';
  document.getElementById('inspectionMessage').value = data.inspection_message || '';
  document.getElementById('storeSettingsForm').addEventListener('submit', async (event) => {
    event.preventDefault();
    try {
      await getJSON('/api/settings/store', {
        method: 'POST',
        body: JSON.stringify({
          name: document.getElementById('storeName').value,
          phone: document.getElementById('storePhone').value,
          description: document.getElementById('storeDescription').value,
          delivery_policy: document.getElementById('deliveryPolicy').value,
          provinces: document.getElementById('storeProvinces').value,
          inspection_message: document.getElementById('inspectionMessage').value
        })
      });
      setAdminStatus('storeSettingsStatus', 'تم الحفظ');
    } catch (err) {
      setAdminStatus('storeSettingsStatus', err.message, false);
    }
  });
}

async function initDeliveryPage() {
  await initStoreSelector('deliveryStoreSelect');
  const data = await getJSON('/api/settings/delivery');
  document.getElementById('baghdadFee').value = data.baghdad_fee ?? 5000;
  document.getElementById('otherFee').value = data.other_fee ?? 5000;
  document.getElementById('deliveryTime').value = data.delivery_time || '';
  document.getElementById('fastDelivery').checked = !!data.fast_delivery;
  document.getElementById('inspectionMessage').value = data.inspection_message || '';
  document.getElementById('deliverySettingsForm').addEventListener('submit', async (event) => {
    event.preventDefault();
    try {
      await getJSON('/api/settings/delivery', {
        method: 'POST',
        body: JSON.stringify({
          baghdad_fee: Number(document.getElementById('baghdadFee').value),
          other_fee: Number(document.getElementById('otherFee').value),
          delivery_time: document.getElementById('deliveryTime').value,
          fast_delivery: document.getElementById('fastDelivery').checked,
          inspection_message: document.getElementById('inspectionMessage').value
        })
      });
      setAdminStatus('deliverySettingsStatus', 'تم الحفظ');
    } catch (err) {
      setAdminStatus('deliverySettingsStatus', err.message, false);
    }
  });
}

async function initMaintenancePage() {
  previewOldMessages();
  const key = new URLSearchParams(location.search).get('key') || '';
  document.getElementById('fullBackupLink').href = `/api/export/full-backup?key=${encodeURIComponent(key)}`;
  const data = await getJSON('/api/settings/overview');
  const m = data.maintenance || {};
  document.getElementById('maintenanceGrid').innerHTML = [
    ['قاعدة البيانات', m.database_path || '-'],
    ['حجم قاعدة البيانات', `${Math.round((m.database_size || 0) / 1024)} KB`],
    ['عدد المنتجات', m.products_count || 0]
  ].map(([label, value]) => `<div><small>${adminEsc(label)}</small><strong>${adminEsc(value)}</strong></div>`).join('');
}

let fullRestoreBusy = false;
function selectFullBackup(input) {
  const file = input.files?.[0];
  document.getElementById('restoreFileInfo').textContent = file ? `${file.name} — ${(file.size / 1048576).toFixed(1)} MB` : 'لم يتم اختيار ملف بعد';
  document.getElementById('restoreStart').disabled = !file || fullRestoreBusy;
}

async function restoreFullBackup(input) {
  const file = input.files?.[0];
  if (!file || fullRestoreBusy) return;
  if (!file.name.toLowerCase().endsWith('.zip') || !file.size) {
    document.getElementById('restoreFileInfo').textContent = 'اختر ملف ZIP غير فارغ.';
    return;
  }
  if (!confirm('ستُستبدل البيانات الحالية ببيانات النسخة، مع حفظ قاعدة البيانات الحالية للطوارئ. هل تريد بدء الاستعادة؟')) return;
  fullRestoreBusy = true;
  input.disabled = true;
  const button = document.getElementById('restoreStart');
  button.disabled = true;
  const progress = document.getElementById('restoreProgress');
  const stage = document.getElementById('restoreStage');
  const percent = document.getElementById('restorePercent');
  const status = document.getElementById('restoreStatus');
  document.getElementById('restoreProgressPanel').hidden = false;
  document.getElementById('restoreDone').hidden = true;
  progress.value = 0;
  stage.textContent = '1 / 2 — رفع النسخة';
  percent.textContent = '0%';
  status.textContent = 'جارٍ إرسال الملف، أبقِ الصفحة مفتوحة.';
  const guard = event => { event.preventDefault(); event.returnValue = ''; };
  window.addEventListener('beforeunload', guard);
  const processing = () => {
    stage.textContent = '2 / 2 — فحص النسخة واستعادة البيانات';
    progress.removeAttribute('value');
    percent.textContent = 'اكتمل الرفع';
    status.textContent = 'جارٍ فحص النسخة وحفظ قاعدة البيانات الحالية ثم استعادة البيانات والصور. ننتظر تأكيد الخادم.';
  };
  try {
    const key = new URLSearchParams(location.search).get('key') || '';
    const form = new FormData(); form.append('file', file);
    const result = await new Promise((resolve, reject) => {
      const xhr = new XMLHttpRequest();
      xhr.open('POST', `/api/import/full-backup?key=${encodeURIComponent(key)}`);
      xhr.upload.onprogress = event => {
        if (!event.lengthComputable) { progress.removeAttribute('value'); return; }
        const value = Math.min(100, Math.round(event.loaded / event.total * 100));
        progress.value = value; percent.textContent = `${value}%`;
      };
      xhr.upload.onload = processing;
      xhr.onload = () => {
        let data;
        try { data = JSON.parse(xhr.responseText); }
        catch {
          const reason = ({413: 'حجم الملف تجاوز حد الرفع لدى الخادم.', 502: 'تعطل اتصال الاستضافة بالتطبيق.', 503: 'الخادم مشغول أو غير متاح.', 504: 'انتهت مهلة انتظار الاستضافة.'})[xhr.status] || 'وصل رد غير متوقع من الخادم.';
          reject(new Error(`${reason} (HTTP ${xhr.status}) تحقق من حالة البيانات قبل تكرار الاستعادة.`)); return;
        }
        if (xhr.status < 200 || xhr.status >= 300 || !data.ok) {
          reject(new Error(data.error || 'تعذرت الاستعادة. تحقق من حالة البيانات قبل إعادة المحاولة.')); return;
        }
        resolve(data);
      };
      xhr.onerror = () => reject(new Error('انقطع الاتصال. قد تستمر الاستعادة على الخادم؛ تحقق من البيانات قبل تكرارها.'));
      xhr.onabort = () => reject(new Error('توقف الاتصال؛ تحقق من حالة الاستعادة قبل تكرارها.'));
      xhr.send(form);
    });
    progress.value = 100; percent.textContent = '100%';
    stage.textContent = 'اكتملت الاستعادة';
    status.textContent = `تمت استعادة ${result.products || 0} منتج و${result.images || 0} صورة بنجاح.`;
    document.getElementById('restoreDone').hidden = false;
    input.value = '';
  } catch (error) {
    stage.textContent = 'الاستعادة تحتاج مراجعة';
    progress.value = 0; percent.textContent = '';
    status.textContent = error.message;
  } finally {
    fullRestoreBusy = false; input.disabled = false;
    window.removeEventListener('beforeunload', guard);
    selectFullBackup(input);
  }
}

async function restoreProductsBackup(input) {
  if (!input.files?.[0]) return;
  if (!confirm('سيتم استبدال كتالوج المنتجات الحالي. هل تريد المتابعة؟')) { input.value = ''; return; }
  const key = new URLSearchParams(location.search).get('key') || '';
  const form = new FormData(); form.append('file', input.files[0]);
  try {
    const response = await fetch(`/api/import/products?key=${encodeURIComponent(key)}`, {method:'POST', body:form});
    const result = await response.json();
    if (!response.ok) throw new Error(result.error || 'تعذرت الاستعادة');
    alert(`تمت استعادة ${result.count || 0} منتج بنجاح.`);
  } catch (error) { alert(error.message); }
  input.value = '';
}

async function restoreDatabaseBackup(input) {
  if (!input.files?.[0]) return;
  if (!confirm('سيتم استبدال قاعدة البيانات الحالية بالنسخة المحددة. هل تريد المتابعة؟')) { input.value = ''; return; }
  const key = new URLSearchParams(location.search).get('key') || '';
  const form = new FormData();
  form.append('file', input.files[0]);
  try {
    const response = await fetch(`/api/import/database?key=${encodeURIComponent(key)}`, {method: 'POST', body: form});
    const result = await response.json();
    if (!response.ok) throw new Error(result.error || 'تعذرت الاستعادة');
    alert('تمت استعادة قاعدة البيانات بنجاح. حدّث الصفحة.');
  } catch (error) { alert(error.message); }
  input.value = '';
}

async function closeAllHumanReviews() {
  const button = document.getElementById('closeAllHumanReviews');
  const status = document.getElementById('closeAllHumanReviewsStatus');
  if (button.disabled) return;
  if (!confirm('إغلاق جميع المراجعات وبلاغات المشاكل المفتوحة في كل المتاجر؟ لن تُحذف المحادثات أو الطلبات ولن يتم تشغيل الرد الآلي.')) return;
  button.disabled = true;
  status.textContent = 'جارٍ إغلاق الحالات…';
  try {
    const key = new URLSearchParams(location.search).get('key') || '';
    const response = await fetch(`/api/maintenance/close_human_reviews?key=${encodeURIComponent(key)}`, {method: 'POST'});
    const data = await response.json();
    if (!response.ok || !data.ok) throw new Error(data.error || 'تعذر إغلاق الحالات');
    status.textContent = `تم إغلاق حالات ${data.closed_conversations} محادثة: ${data.closed_reviews} مراجعة و${data.closed_problems} بلاغ مشكلة. حدّث قائمة المحادثات لعرض النتيجة.`;
  } catch (error) {
    status.textContent = `لم يكتمل الإغلاق: ${error.message}`;
  } finally {
    button.disabled = false;
  }
}

async function clearBrowserCacheAndReload() {
  try {
    if ('caches' in window) {
      const cacheNames = await caches.keys();
      await Promise.all(cacheNames.map(name => caches.delete(name)));
    }
    if ('serviceWorker' in navigator) {
      const registrations = await navigator.serviceWorker.getRegistrations();
      for (const registration of registrations) {
        await registration.unregister();
      }
    }
    try {
      sessionStorage.clear();
      localStorage.clear();
    } catch (err) {}
    const url = new URL(window.location.href);
    url.searchParams.set('_refresh', Date.now().toString());
    window.location.href = url.toString();
  } catch (error) {
    window.location.reload();
  }
}

let storageCleanupReady=false;
function storageSummary(data){
  const rows=Object.values(data.deleted_rows || {}).reduce((sum,n)=>sum+Number(n),0);
  return `${data.images || 0} صور غير مستخدمة (${((data.image_bytes || 0)/1048576).toFixed(1)} ميغابايت) و${rows} سجلات تشغيل قديمة. الرسائل والطلبات والمكتبة محفوظة.`;
}
async function storageAction(action){
  const preview=document.getElementById('storagePreview'),run=document.getElementById('storageCleanup'),status=document.getElementById('storageCleanupStatus');
  preview.disabled=true;run.disabled=true;status.textContent=action==='preview'?'جاري فحص المساحة…':'جاري تنظيف المساحة…';
  try{
    const key=new URLSearchParams(location.search).get('key') || '';
    const response=await fetch(`/api/maintenance/storage/${action}?key=${encodeURIComponent(key)}`,{method:'POST'});
    const data=await response.json();if(!response.ok || !data.ok)throw Error(data.error || 'تعذر التنظيف');
    storageCleanupReady=action==='preview';
    status.textContent=(action==='preview'?'يمكن تنظيف: ':'تم تنظيف: ')+storageSummary(data)+(action==='cleanup'?(data.compacted?' تم ضغط قاعدة البيانات.':' سيستخدم النظام المساحة الفارغة مجدداً؛ يمكن ضغط القاعدة بعد انتهاء المهام الجارية.'):'');
  }catch(error){storageCleanupReady=false;status.textContent=error.message;}
  finally{preview.disabled=false;run.disabled=!storageCleanupReady;}
}
function previewStorageCleanup(){return storageAction('preview');}
function runStorageCleanup(){
  if(!storageCleanupReady)return;
  if(confirm('تنظيف الملفات والسجلات غير اللازمة الظاهرة في الفحص؟ تبقى الرسائل والطلبات وصور المكتبة.'))return storageAction('cleanup');
}

let retentionInfo=null;
async function retentionCall(action,body){
  const key=new URLSearchParams(location.search).get('key') || '';
  const response=await fetch(`/api/maintenance/messages/${action}?key=${encodeURIComponent(key)}`,{
    method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body || {})});
  const data=await response.json();
  if(!response.ok || !data.ok)throw Error(data.error || 'تعذر تنفيذ الطلب');
  return data;
}
function retentionControls(busy){
  document.getElementById('retentionPreview').disabled=busy;
  document.getElementById('retentionDelete').disabled=busy || !retentionInfo?.rows;
  document.getElementById('retentionDaily').disabled=busy || !retentionInfo;
}
async function previewOldMessages(){
  const status=document.getElementById('retentionStatus');
  retentionControls(true);status.textContent='جارٍ الفحص…';
  try{
    retentionInfo=await retentionCall('preview');
    document.getElementById('retentionDaily').checked=retentionInfo.daily;
    status.textContent=retentionInfo.rows?`سيُحذف ${retentionInfo.messages} رسالة قبل ${retentionInfo.before}، وتبقى ${retentionInfo.kept} رسالة.`:'لا توجد رسائل أقدم من 30 يوماً.';
  }catch(error){retentionInfo=null;status.textContent=error.message;}
  finally{retentionControls(false);}
}
async function deleteOldMessages(){
  if(!retentionInfo?.rows)return;
  if(!confirm(`حذف ${retentionInfo.messages} رسالة قبل ${retentionInfo.before} من جميع المتاجر نهائياً؟ لا يمكن التراجع بدون نسخة احتياطية.`))return;
  const status=document.getElementById('retentionStatus');
  let total=0;
  retentionControls(true);
  try{
    for(;;){
      status.textContent=`جارٍ الحذف… ${total} من ${retentionInfo.messages} رسالة. أبقِ الصفحة مفتوحة.`;
      const data=await retentionCall('delete',{confirm:retentionInfo.before});
      total+=data.messages;
      if(data.finished)break;
    }
    retentionInfo.rows=0;
    status.textContent=`تم حذف ${total} رسالة قديمة. لتصغير حجم قاعدة البيانات اضغط «تنظيف المساحة الآن» بوقت هادئ.`;
  }catch(error){status.textContent=`توقف الحذف بعد ${total} رسالة: ${error.message}. أعد الفحص للمتابعة.`;retentionInfo=null;}
  finally{retentionControls(false);}
}
async function toggleDailyRetention(input){
  const status=document.getElementById('retentionStatus'),enabled=input.checked;
  if(!retentionInfo){input.checked=!enabled;return;}
  if(enabled && !confirm(`تشغيل الحذف اليومي؟ يبدأ خلال دقائق بحذف كل الرسائل قبل ${retentionInfo.before} من جميع المتاجر نهائياً.`)){input.checked=false;return;}
  retentionControls(true);
  try{
    await retentionCall('daily',{enabled,confirm:retentionInfo.before});
    status.textContent=enabled?'الحذف اليومي يعمل.':'الحذف اليومي متوقف.';
  }catch(error){input.checked=!enabled;status.textContent=error.message;}
  finally{retentionControls(false);}
}
