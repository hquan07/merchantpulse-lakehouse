'use strict';
const $ = id => document.getElementById(id);
const number = new Intl.NumberFormat('vi-VN', {maximumFractionDigits: 2});
const esc = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const moneyFields = /revenue|amount|ticket|settlement|fee|diff/;
const percentFields = /rate|growth_pct|growth_15d|growth_mtd|percentile/;
const labels = {revenue_30d:'Doanh thu 30 ngày',txn_count_30d:'GD thành công 30 ngày',avg_ticket_30d:'Ticket TB 30 ngày',revenue_15d:'Doanh thu 15 ngày',revenue_15d_prev:'DT 15 ngày trước',growth_15d:'Tăng trưởng 15 ngày',revenue_mtd:'Doanh thu MTD',growth_mtd:'Tăng trưởng MTD',active_store_count:'Store hoạt động',pos_store_count:'Store có POS',net_settlement_30d:'Quyết toán ròng 30 ngày',fee_30d:'Phí 30 ngày',revenue:'Doanh thu',net_revenue:'Doanh thu ròng',txn_count:'GD thành công',failed_txn_count:'GD thất bại',refund_amount:'Tiền hoàn',refund_count:'GD hoàn',avg_ticket:'Ticket TB',success_rate:'Tỷ lệ thành công',refund_rate:'Tỷ lệ tiền hoàn',merchant_id:'Mã merchant',merchant_name:'Merchant',store_id:'Mã store',store_name:'Cửa hàng',mcc_name:'Ngành MCC',province_name:'Tỉnh / thành',province_code:'Mã tỉnh',rank:'Hạng MCC',prev_rank:'Hạng kỳ trước',rank_change:'Thay đổi hạng',growth_pct:'Tăng trưởng',percentile:'Percentile',merchants_in_mcc:'Merchant trong MCC',geo_level:'Cấp địa lý',geo_code:'Mã khu vực',geo_name:'Khu vực',area:'Vùng',merchant_count:'Số merchant',store_count:'Số store',same_period_prev_revenue:'DT cùng kỳ trước',growth_rank:'Hạng tăng trưởng',is_fast_growing:'Tăng trưởng nhanh',txn_date:'Ngày giao dịch',recon_status:'Trạng thái',core_amount:'Tiền Core',switch_amount:'Tiền Switch',diff_amount:'Core − Switch',exception_count:'GD sai lệch',absolute_group_diff:'Tổng |lệch nhóm|',merchants:'Merchant có báo cáo',regions:'Khu vực',pos_txn_count:'GD POS',qr_txn_count:'GD QR'};
const screens = {
 overview:{title:'Tổng quan hoạt động',subtitle:'Theo dõi dòng thanh toán và hiệu quả kinh doanh merchant.',table:'Merchant theo doanh thu',chart:'Diễn biến doanh thu',note:'Doanh thu = PAYMENT thành công. Doanh thu ròng = doanh thu − tiền hoàn thành công, ghi nhận vào ngày hoàn. Ticket = tổng doanh thu / GD thành công. Tỷ lệ thành công = GD thành công / (thành công + thất bại). Tỷ lệ tiền hoàn = tiền hoàn / doanh thu.',sort:{revenue:'Doanh thu ↓',name:'Tên merchant ↑'}},
 sales:{title:'Phân tích doanh thu',subtitle:'Kỳ ngày, tuần và tháng · thuộc tính tại ngày giao dịch.',table:'Doanh thu theo cửa hàng',chart:'Doanh thu trong kỳ',note:'KPI tổng hợp từ báo cáo store theo kỳ. Tỷ lệ luôn được tính từ tổng tử số / tổng mẫu số. Tăng trưởng so cùng số ngày của kỳ trước. Không gộp trung bình tỷ lệ giữa các cửa hàng.',sort:{revenue:'Doanh thu ↓',growth:'Tăng trưởng ↓',name:'Tên store ↑'}},
 merchant:{title:'Xếp hạng merchant',subtitle:'So sánh trong ngành MCC và mở hồ sơ Merchant 360.',table:'Bảng xếp hạng trong MCC',chart:'Merchant dẫn đầu trang này',note:'Hạng được tính sẵn trong cùng MCC và kỳ, giữ nguyên khi lọc merchant. Rank change dương nghĩa là lên hạng. Nhấn mã merchant để xem snapshot 360 mới nhất và gợi ý sản phẩm; snapshot này độc lập với kỳ ranking.',sort:{revenue:'Doanh thu ↓',rank:'Hạng MCC ↑',growth:'Tăng trưởng ↓'}},
 region:{title:'Tăng trưởng khu vực',subtitle:'Từ tỉnh / thành đến quận / huyện và chi nhánh.',table:'Hiệu quả theo cấp địa lý',chart:'Khu vực theo doanh thu',note:'Chỉ tổng hợp một cấp địa lý mỗi lần để tránh đếm trùng. Không cộng số merchant/store của nhiều vùng vì một merchant có thể xuất hiện ở nhiều nơi. Growth dùng cùng kỳ trước; kỳ thiếu coverage được đánh dấu rõ.',sort:{revenue:'Doanh thu ↓',growth:'Tăng trưởng ↓',name:'Tên khu vực ↑'}},
 pos:{title:'Đối soát POS',subtitle:'Theo dõi chênh lệch giữa Core và Switch theo merchant / ngày.',table:'Chi tiết đối soát',chart:'Giao dịch theo trạng thái',note:'Chênh lệch có dấu = tiền Core − tiền Switch. Tổng |lệch nhóm| cộng trị tuyệt đối trên grain merchant × ngày × trạng thái, không phải tổng sai lệch tuyệt đối từng giao dịch. GD sai lệch gồm mọi trạng thái khác MATCHED.',sort:{difference:'|Chênh lệch| ↓',date:'Ngày mới nhất',name:'Tên merchant ↑'}}
};
let meta, tab='overview', page=1, data, loading=false, generation=0, contextNotice='';
let selectedMetric='', selectedMerchant='';
const shared = {};
const tabNames=['overview','sales','merchant','region','pos'];
const tabFilters={overview:['province_code','mcc_code','merchant_id','store_id'],sales:['province_code','mcc_code','merchant_id','store_id'],merchant:['mcc_code','merchant_id'],region:['province_code','area','geo_level','geo_code'],pos:['merchant_id','recon_status']};
function stateFromUrl() {
 const q=new URLSearchParams(location.search), state={};
 for(const key of Object.keys(shared)) delete shared[key];
 const candidate=q.get('tab'); tab=tabNames.includes(candidate)?candidate:'overview';
 for(const key of ['start','end','period_type','sort','search','province_code','mcc_code','merchant_id','store_id','area','geo_level','geo_code','recon_status']) if(q.has(key)) state[key]=q.get(key);
 const p=Number(q.get('page')); state.page=Number.isInteger(p)&&p>0&&p<=2000?p:1;
 // Thiếu ngày thì lấy tháng mới nhất có trong Gold; meta luôn được tải trước
 const latest=meta.periods.find(r=>r.period_type==='M')||meta.periods[0]||{};
 if(!/^\d{4}-\d{2}-\d{2}$/.test(state.start||'')) state.start=latest.period_start;
 if(!/^\d{4}-\d{2}-\d{2}$/.test(state.end||'')) state.end=latest.period_end;
 Object.assign(shared,state); page=state.page;
}
async function get(path) {const r=await fetch(path); const body=await r.json(); if(!r.ok) throw new Error(body.error || 'Không tải được dữ liệu'); return body;}
function option(value,text,selected) {return `<option value="${esc(value)}" ${String(value)===String(selected)?'selected':''}>${esc(text)}</option>`;}
function select(name,title,opts,current,all=true) {return `<label>${title}<select name="${name}">${all?option('','Tất cả',current):''}${opts.map(([v,t])=>option(v,t,current)).join('')}</select></label>`;}
function form() {
 const p=shared; let html='';
 if(['sales','merchant','region'].includes(tab)) {
  const periods=meta.periods.map(r=>[`${r.period_type}|${r.period_start}|${r.period_end}`,`${{D:'Ngày',W:'Tuần',M:'Tháng'}[r.period_type]} · ${r.period_start} → ${r.period_end}`]);
  const current=`${p.period_type||'M'}|${p.start||''}|${p.end||''}`;
  const preferred=periods.find(([v])=>v===current)?.[0]||periods.find(([v])=>v.startsWith('M|'))?.[0]||periods[0]?.[0];
  if(preferred!==current) contextNotice='Màn hình này chỉ có các kỳ Gold đã tổng hợp; đã chọn kỳ có sẵn. Hãy kiểm tra khoảng ngày trước khi dùng kết quả.';
  html+=select('period','Kỳ Gold có sẵn',periods,preferred,false);
 } else {
  html+=`<label>Từ ngày<input type="date" name="start" value="${esc(p.start||'')}" required></label><label>Đến ngày<input type="date" name="end" value="${esc(p.end||'')}" required></label>`;
 }
 html+=`<label>Tìm theo tên<input name="search" placeholder="Merchant, store hoặc khu vực" value="${esc(p.search||'')}" maxlength="64" autocomplete="off"></label>`;
 if(['overview','sales','region'].includes(tab)) html+=select('province_code','Tỉnh / thành',meta.provinces.map(r=>[r.province_code,`${r.province_code} · ${r.province_name}`]),p.province_code);
 if(['overview','sales','merchant'].includes(tab)) html+=select('mcc_code','Ngành MCC',meta.mcc.map(r=>[r.mcc_code,`${r.mcc_code} · ${r.mcc_name}`]),p.mcc_code);
 if(tab==='region') {
  html+=select('geo_level','Cấp địa lý',[['PROVINCE','Tỉnh / thành'],['DISTRICT','Quận / huyện'],['BRANCH','Chi nhánh']],p.geo_level||'PROVINCE',false);
  html+=select('area','Vùng',meta.areas.map(r=>[r.area,r.area]),p.area);
  html+=`<label>Mã khu vực<input name="geo_code" placeholder="Ví dụ: mã tỉnh" value="${esc(p.geo_code||'')}" maxlength="64"></label>`;
 } else html+=`<label>Mã merchant<input name="merchant_id" placeholder="Nhập mã merchant" value="${esc(p.merchant_id||'')}" maxlength="64"></label>`;
 if(['overview','sales'].includes(tab)) html+=`<label>Mã store<input name="store_id" placeholder="Nhập mã store" value="${esc(p.store_id||'')}" maxlength="64"></label>`;
 if(tab==='pos') html+=select('recon_status','Trạng thái',[['EXCEPTIONS','Tất cả sai lệch'],...meta.statuses.map(r=>[r.recon_status,r.recon_status])],p.recon_status);
 html+=select('sort','Sắp xếp',Object.entries(screens[tab].sort),p.sort||Object.keys(screens[tab].sort)[0],false);
 $('filters').innerHTML=html+'<button class="primary" type="submit">Áp dụng</button>';
}
function params() {
 const p=Object.fromEntries(new FormData($('filters')));
 for(const [key,value] of Object.entries(p)) if(key!=='period') {if(value)shared[key]=value;else delete shared[key];}
 if(p.period) {const [kind,start,end]=p.period.split('|');Object.assign(shared,{period_type:kind,start,end});}
 const q=new URLSearchParams();
 for(const key of tabFilters[tab]) if(shared[key]) q.set(key,shared[key]);
 for(const key of ['start','end','period_type','search','sort']) if(shared[key]) q.set(key,shared[key]);
 q.set('page',page); return q;
}
function writeUrl(mode='replace') {
 const q=new URLSearchParams({tab});
 for(const key of ['start','end','period_type','sort','search']) if(shared[key]) q.set(key,shared[key]);
 for(const key of tabFilters[tab]) if(shared[key]) q.set(key,shared[key]);
 q.set('page',String(page));
 const url=`${location.pathname}?${q}`;
 if(mode==='push') history.pushState(null,'',url); else history.replaceState(null,'',url);
}
function captureForm() {
 if(!$('filters').elements.length) return;
 const values=Object.fromEntries(new FormData($('filters')));
 for(const [key,value] of Object.entries(values)) if(key!=='period') {if(value)shared[key]=value;else delete shared[key];}
 if(values.period) {const [kind,start,end]=values.period.split('|');Object.assign(shared,{period_type:kind,start,end});}
}
function fmt(key,value) {
 if(value===null||value===undefined) return '—';
 if(percentFields.test(key)) return `${Number(value)>=0&&key.startsWith('growth')?'+':''}${number.format(Number(value)*100)}%`;
 if(key==='rank_change') return `${Number(value)>0?'+':''}${number.format(Number(value))}`;
 if(typeof value==='boolean') return value?'Có':'Không';
 if(moneyFields.test(key)||typeof value==='number') return number.format(Number(value));
 return String(value);
}
function freshness(rows) {
 const relevant={overview:['rpt_store_daily'],sales:['rpt_store_daily','rpt_store_period'],merchant:['rpt_merchant_rank_mcc','mart_merchant_360'],region:['rpt_region_period'],pos:['rpt_pos_recon_daily']}[tab];
 const current=rows.filter(r=>relevant.includes(r.table_name));
 const stamps=current.map(r=>r.gold_updated_at).filter(Boolean).sort();
 $('freshness').textContent=`Gold last updated: ${stamps.at(-1)||'chưa có snapshot'} · Báo cáo tới ${data?.filters?.end||'—'} · cob_dt ${data?.summary?.[0]?.data_cob_dt||'—'} · ${stamps.length} bảng`;
 $('freshness-detail').innerHTML=rows.map(r=>`<p><b>${esc(r.table_name)}</b><br>${esc(r.gold_updated_at||'Chưa có snapshot')}</p>`).join('')+'<p>Thời điểm commit Iceberg, tách biệt với ngày báo cáo. Các bảng không có transaction chung.</p>';
}
const metricHelp = {
 net_revenue:'Doanh thu trừ tiền hoàn thành công, theo ngày ghi nhận hoàn.',
 revenue:'Tổng PAYMENT thành công trong phạm vi đã lọc.',
 txn_count:'Số giao dịch thành công; riêng POS là số bản ghi đối soát.',
 avg_ticket:'Tổng doanh thu / số giao dịch thành công.',
 success_rate:'Thành công / (thành công + thất bại).',
 refund_rate:'Tiền hoàn / doanh thu, không phải tỷ lệ số giao dịch.',
 refund_amount:'Tiền hoàn thành công ghi nhận trong kỳ.',
 failed_txn_count:'Số PAYMENT thất bại trong kỳ.',
 pos_txn_count:'Số PAYMENT thành công qua POS trong khoảng ngày đã lọc.',
 qr_txn_count:'Số PAYMENT thành công qua QR trong khoảng ngày đã lọc.',
 refund_count:'Số giao dịch hoàn thành công ghi nhận trong kỳ; khác với số PAYMENT thất bại.',
 merchants:'Số merchant có báo cáo trong kỳ và MCC đã lọc; hạng vẫn giữ nguyên.',
 regions:'Số khu vực thuộc đúng một cấp địa lý đang chọn.',
 core_amount:'Tổng tiền Core trong nhóm dữ liệu đang lọc.',
 switch_amount:'Tổng tiền Switch trong nhóm dữ liệu đang lọc.',
 diff_amount:'Tổng Core − Switch có dấu; các nhóm có thể bù trừ nhau.',
 absolute_group_diff:'Cộng |Core − Switch| theo nhóm merchant × ngày × trạng thái.',
 exception_count:'Mọi trạng thái đối soát khác MATCHED. Chọn để xem các nhóm này.'
};
function metricKeys() {
 return tab==='pos'?['exception_count','absolute_group_diff','diff_amount','txn_count','core_amount','switch_amount']:tab==='merchant'?['merchants','revenue']:tab==='region'?['revenue','txn_count','regions']:tab==='sales'?['revenue','net_revenue','avg_ticket','refund_amount','refund_count','refund_rate']:['revenue','txn_count','success_rate','failed_txn_count','pos_txn_count','qr_txn_count'];
}
function metricGroup(index) {
 const groups=tab==='overview'?{0:['Hoạt động thanh toán','Giá trị và độ ổn định trong khoảng ngày đã chọn'],4:['Cơ cấu kênh thanh toán','Số giao dịch thành công theo kênh POS / QR']}:tab==='sales'?{0:['Giá trị bán hàng','Doanh thu gộp, ròng và giá trị giao dịch trung bình'],3:['Hoàn tiền trong kỳ','Ghi nhận theo ngày hoàn tiền, có thể liên quan giao dịch của kỳ trước']}:{};
 const group=groups[index];
 return group?`<div class="kpi-group"><h2>${esc(group[0])}</h2><p>${esc(group[1])}</p></div>`:'';
}
function cards(summary) {
 const keys=metricKeys();
 $('kpis').dataset.layout=tab;
 $('kpis').innerHTML=keys.map((k,i)=>`${metricGroup(i)}<button type="button" class="kpi ${tab==='overview'&&i>=4?'channel-kpi':''} ${i===0?'primary-kpi':''} ${['exception_count','absolute_group_diff','failed_txn_count'].includes(k)?'attention-kpi':''}" data-metric="${k}" aria-pressed="${selectedMetric===k}"><span class="label">${esc(tab==='pos'&&k==='txn_count'?'GD đối soát':labels[k])}</span><strong>${esc(fmt(k,summary[k]))}</strong><small>${moneyFields.test(k)?'VND · ':''}${esc(data.filters.start)} → ${esc(data.filters.end)}</small><span class="kpi-action">${k==='exception_count'?'Xem nhóm sai lệch':canTrend(k)?'Xem xu hướng':'Xem ý nghĩa / dữ liệu'} →</span></button>`).join('');
 $('kpis').querySelectorAll('[data-metric]').forEach(el=>el.addEventListener('click',()=>{
  selectedMetric=el.dataset.metric;
  if(tab==='pos'&&selectedMetric==='exception_count') {applySelection({recon_status:'EXCEPTIONS'});return;}
  render();
  if((tab==='merchant'||tab==='region')&&!canTrend(selectedMetric)) $('table-title').scrollIntoView({behavior:'smooth',block:'center'});
 }));
 $('metric-detail').textContent=selectedMetric?`${labels[selectedMetric]}: ${metricHelp[selectedMetric]||''}`:'Chọn KPI để xem ý nghĩa hoặc xu hướng. Chọn cột / điểm trên biểu đồ để xem dữ liệu liên quan.';
 $('metric-detail').hidden=false;
}
function canTrend(key) {
 return ['overview','sales'].includes(tab)?['revenue','net_revenue','txn_count'].includes(key):tab==='pos'?['core_amount','switch_amount','diff_amount','absolute_group_diff'].includes(key):tab==='region'&&['revenue','txn_count'].includes(key);
}
function applySelection(values) {
 captureForm();Object.assign(shared,values);page=1;contextNotice='';form();load({history:'push'});
}
function selectRegion(row) {
 if(row.geo_level==='PROVINCE') applySelection({province_code:row.geo_code,geo_level:'DISTRICT',geo_code:''});
 else applySelection({geo_code:row.geo_code});
}
function selectDay(day) {
 if(tab==='sales'&&!meta.periods.some(r=>r.period_type==='D'&&r.period_start===day&&r.period_end===day)) {
  $('metric-detail').textContent=`Chưa có kỳ Gold ngày ${day}; giữ nguyên phạm vi báo cáo.`;return;
 }
 applySelection({start:day,end:day,period_type:'D'});
}
function bars(rows,name,value) {
 const max=Math.max(...rows.map(r=>Math.abs(Number(r[value]))),1);
 return rows.map((r,i)=>`<button type="button" class="bar-row" data-bar="${i}" aria-label="${esc(r[name])}: ${esc(fmt(value,r[value]))}${moneyFields.test(value)?' VND':''}. ${tab==='pos'?'Lọc trạng thái':tab==='region'?'Xem khu vực':'Chọn merchant trong bảng'}"><span title="${esc(r[name])} · ${esc(fmt(value,r[value]))}${moneyFields.test(value)?' VND':''}">${esc(r[name])}</span><svg class="bar-track" viewBox="0 0 100 12" preserveAspectRatio="none" aria-hidden="true"><rect width="${100*Math.abs(Number(r[value]))/max}" height="12" rx="3" fill="#2b9477"/></svg><span>${esc(compact(r[value]))}</span></button>`).join('');
}
function drawCharts() {
 const regionMetric=selectedMetric==='txn_count'?'txn_count':'revenue';
 const rows=tab==='merchant'?data.rows.slice(0,10):data.chart;
 $('chart-title').textContent=tab==='region'?`${labels[regionMetric]} theo khu vực (12 vùng dẫn đầu doanh thu)`:screens[tab].chart;
 $('chart').innerHTML=tab==='region'?bars(rows,'geo_name',regionMetric):tab==='pos'?bars(rows,'recon_status','txn_count'):tab==='merchant'?bars(rows,'merchant_name','revenue'):line(rows,canTrend(selectedMetric)?[selectedMetric]:['revenue','net_revenue']);
 $('chart-extra').innerHTML=tab==='pos'?line(data.trend,canTrend(selectedMetric)?[selectedMetric]:['diff_amount']):'';
 $('chart').querySelectorAll('[data-bar]').forEach(el=>el.addEventListener('click',()=>{
  const row=rows[Number(el.dataset.bar)];
  if(tab==='pos') applySelection({recon_status:row.recon_status});
  else if(tab==='region') selectRegion(row);
  else {selectedMerchant=row.merchant_id;table(data.rows);const target=$('tbody').querySelector('[data-selected="true"]');target?.scrollIntoView({behavior:'smooth',block:'center'});target?.focus();$('metric-detail').innerHTML=`${esc(row.merchant_name)} · ${esc(row.merchant_id)} — Đã chọn hàng trong bảng. <button type="button" id="open-selected-profile">Mở Merchant 360</button>`;$('open-selected-profile').addEventListener('click',()=>profile(row.merchant_id));}
 }));
 document.querySelectorAll('[data-day]').forEach(el=>{
  const announce=()=>{$('point-detail').textContent=el.getAttribute('aria-label');};
  el.addEventListener('mouseenter',announce);el.addEventListener('focus',announce);
  el.addEventListener('click',()=>selectDay(el.dataset.day));
  el.addEventListener('keydown',e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();selectDay(el.dataset.day);}});
 });
}
function compact(n){return new Intl.NumberFormat('vi-VN',{notation:'compact',maximumFractionDigits:1}).format(Number(n));}
function line(rows,fields) {
 if(!rows.length)return '<div class="empty">Không có dữ liệu trong phạm vi này.</div>';
 const width=720,height=180,left=52,top=12,bottom=145;
 const values=rows.flatMap(r=>fields.map(k=>Number(r[k]||0))), max=Math.max(...values,1),min=Math.min(...values,0),range=max-min||1;
 const x=i=>left+(width-left-15)*i/Math.max(rows.length-1,1),y=v=>bottom-(bottom-top)*(v-min)/range;
 let svg=`<div class="legend">${fields.map((k,i)=>`<span>${i?'◦':'●'} ${esc(labels[k])}</span>`).join('')}</div><svg role="group" aria-label="Biểu đồ xu hướng. Chọn điểm để xem dữ liệu ngày" viewBox="0 0 ${width} ${height}">`;
 for(let i=0;i<4;i++){const v=min+range*i/3;svg+=`<line x1="${left}" x2="${width}" y1="${y(v)}" y2="${y(v)}" stroke="#e6eee7"/><text x="0" y="${y(v)+4}">${esc(compact(v))}</text>`;}
 fields.forEach((k,j)=>{svg+=`<polyline points="${rows.map((r,i)=>`${x(i)},${y(Number(r[k]||0))}`).join(' ')}" fill="none" stroke="${j?'#a2bb78':'#168266'}" stroke-width="2.5"/>`; rows.forEach((r,i)=>{svg+=`<circle tabindex="0" role="button" data-day="${esc(r.txn_date)}" aria-label="${esc(r.txn_date)} · ${esc(labels[k])}: ${esc(fmt(k,r[k]))}${moneyFields.test(k)?' VND':''}. Xem ngày này" cx="${x(i)}" cy="${y(Number(r[k]||0))}" r="5" fill="${j?'#a2bb78':'#168266'}"><title>${esc(r.txn_date)} · ${esc(labels[k])}: ${esc(fmt(k,r[k]))}</title></circle>`;});});
 [0,Math.floor((rows.length-1)/2),rows.length-1].filter((v,i,a)=>a.indexOf(v)===i).forEach(i=>{svg+=`<text x="${x(i)}" y="174" text-anchor="middle">${esc(rows[i].txn_date)}</text>`;});
 return svg+'</svg>';
}
function table(rows) {
 const keys=Object.keys(rows[0]||{});
 $('thead').innerHTML=keys.length?'<tr>'+keys.map(k=>`<th scope="col" class="${selectedMetric===k?'selected-column':''}">${esc(tab==='pos'&&k==='txn_count'?'Số GD đối soát':labels[k]||k)}</th>`).join('')+'<th scope="col">Thao tác</th></tr>':'';
 $('tbody').innerHTML=rows.length?rows.map(r=>`<tr tabindex="-1" data-selected="${r.merchant_id===selectedMerchant}">`+keys.map(k=>`<td class="${selectedMetric===k?'selected-column':''} ${typeof r[k]==='number'||moneyFields.test(k)?'number':''} ${((k.startsWith('growth')||k==='rank_change')&&r[k]!==null)?(Number(r[k])<0?'negative':'positive'):''}">${k==='merchant_id'?`<button data-merchant="${esc(r[k])}" aria-label="Mở Merchant 360 ${esc(r[k])}">${esc(r[k])}</button>`:esc(fmt(k,r[k]))}</td>`).join('')+`<td class="row-actions">${tab==='sales'&&r.merchant_id?`<button data-pos="${esc(r.merchant_id)}" aria-label="Mở đối soát POS cho ${esc(r.merchant_name||r.merchant_id)}">Đối soát POS</button>`:''}${tab==='region'&&r.geo_level==='PROVINCE'?`<button data-region="${esc(r.geo_code)}" aria-label="Xem quận huyện thuộc ${esc(r.geo_name)}">Xem quận / huyện</button>`:''}</td></tr>`).join(''):'<tr><td colspan="12">Không có dữ liệu phù hợp. Hãy đổi bộ lọc.</td></tr>';
 $('tbody').querySelectorAll('[data-merchant]').forEach(el=>el.addEventListener('click',()=>profile(el.dataset.merchant)));
 $('tbody').querySelectorAll('[data-pos]').forEach(el=>el.addEventListener('click',()=>change('pos',()=>{shared.merchant_id=el.dataset.pos;})));
 $('tbody').querySelectorAll('[data-region]').forEach(el=>el.addEventListener('click',()=>{captureForm();shared.province_code=el.dataset.region;shared.geo_level='DISTRICT';delete shared.geo_code;tab='region';page=1;form();load({history:'push'});}));
}
function render() {
 const config=screens[tab],s=data.summary[0]||{},coverage=data.coverage?.[0];
 $('status').className=''; $('status').textContent='';
 if(contextNotice) {$('status').className='warning';$('status').textContent=contextNotice;}
 else if(coverage && (coverage.is_complete===false||coverage.current_complete===false||coverage.previous_complete===false)) {$('status').className='warning';$('status').textContent='Chưa đủ kỳ: coverage hiện tại hoặc kỳ trước chưa hoàn chỉnh. Không hiển thị tăng trưởng / biến động hạng khi kỳ so sánh chưa đủ.';}
 cards(s); freshness(data.freshness); table(data.rows);
 drawCharts();
 $('channel').innerHTML='';
 $('note').textContent=config.note; $('contract').textContent=data.query_contract;
 const total=Number(data.count[0]?.total||0); $('row-count').textContent=`${number.format(total)} dòng · Tối đa 25 dòng/trang`;
 $('page').textContent=`Trang ${page} / ${Math.max(1,Math.ceil(total/25))}`;
 $('prev').disabled=page===1; $('next').disabled=page*25>=total;
 $('export').disabled=!data.rows.length;
}
async function load(options={}) {
 const id=++generation; loading=true;selectedMerchant='';$('point-detail').textContent=''; $('status').className='loading';$('status').textContent='Đang truy vấn Trino…';
 $('kpis').innerHTML='';$('chart').innerHTML='';$('chart-extra').innerHTML='';$('thead').innerHTML='';$('tbody').innerHTML='';$('profile').hidden=true;
 $('prev').disabled=true;$('next').disabled=true;$('export').disabled=true;
 $('freshness').textContent='Đang kiểm tra phiên dữ liệu Gold…';$('channel').innerHTML='';$('note').textContent=screens[tab].note;$('contract').textContent='';$('row-count').textContent='';$('page').textContent='';
 try {const query=params();writeUrl(options.history||'replace');const result=await get(`/api/dashboard/${tab}?${query}`);if(id!==generation)return;data=result;render();}
 catch(e){if(id!==generation)return;data=null;$('status').className='error';$('status').textContent=`${e.message}. Kiểm tra Trino và thử Tải lại dữ liệu.`;}
 finally {if(id===generation)loading=false;}
}
async function profile(merchant) {
 const id=generation, panel=$('profile');panel.hidden=false;panel.textContent='Đang tải Merchant 360…';
 try {const result=await get(`/api/merchant/${encodeURIComponent(merchant)}`);if(id!==generation)return;const r=result.profile[0];
  if(!r){panel.textContent='Không có snapshot 360 cho merchant này.';return;}
  const fields=['revenue_30d','txn_count_30d','avg_ticket_30d','revenue_15d','revenue_15d_prev','growth_15d','revenue_mtd','growth_mtd','active_store_count','pos_store_count','net_settlement_30d','fee_30d'];
  panel.innerHTML=`<h2>${esc(r.merchant_name)} · ${esc(r.merchant_id)}</h2><p>Snapshot mới nhất (as-is) · ${esc(r.cob_dt)} · ${esc(r.mcc_name)} · ${esc(r.size_tier)}. Độc lập với kỳ / bộ lọc của bảng.</p><div class="profile-grid">${fields.map(k=>`<div><small>${esc(labels[k]||k)}</small><strong>${esc(fmt(k,r[k]))}</strong></div>`).join('')}</div><h3>Gợi ý sản phẩm</h3>${result.recommendations.length?result.recommendations.map(r=>`<p><b>${esc(r.product_code)}</b> · ${esc(r.reason)}</p>`).join(''):'<p>Không có gợi ý sản phẩm.</p>'}`;
  panel.scrollIntoView({behavior:'smooth',block:'start'});
 }catch(e){if(id===generation)panel.textContent=e.message;}
}
function change(next,mutate=()=>{}) {
 captureForm();contextNotice='';selectedMetric='';mutate();
 tab=next;page=1;window.scrollTo(0,0);const c=screens[tab];$('title').textContent=c.title;$('subtitle').textContent=c.subtitle;$('table-title').textContent=c.table;$('chart-title').textContent=c.chart;
 $('note-title').textContent=tab==='pos'?'Sai lệch cần theo dõi.':tab==='region'?'Tăng trưởng có cơ sở.':'Dòng tiền, nhìn rõ hơn.';
 document.querySelectorAll('[data-tab]').forEach(el=>{el.classList.toggle('active',el.dataset.tab===tab);el.setAttribute('aria-current',el.dataset.tab===tab?'page':'false');});
 form();load({history:'push'});
}
$('filters').addEventListener('submit',e=>{e.preventDefault();contextNotice='';page=1;load({history:'push'});});
$('refresh').addEventListener('click',async()=>{try{meta=await get('/api/metadata');contextNotice='';if(!$('filters').elements.length)form();load();}catch(e){$('status').className='error';$('status').textContent=e.message;}});
$('prev').addEventListener('click',()=>{if(!loading&&page>1){page--;load({history:'push'});}});$('next').addEventListener('click',()=>{if(!loading){page++;load({history:'push'});}});
$('export').addEventListener('click',()=>{if(!data?.rows.length)return;const keys=Object.keys(data.rows[0]);const quote=v=>{const text=String(v??'');const safe=typeof v==='number'?text:text.replace(/^[=+@-]/,"'$&");return '"'+safe.replace(/"/g,'""')+'"';};const csv='\uFEFF'+[keys,...data.rows.map(r=>keys.map(k=>r[k]))].map(row=>row.map(quote).join(',')).join('\r\n');const url=URL.createObjectURL(new Blob([csv],{type:'text/csv;charset=utf-8'}));const a=document.createElement('a');a.href=url;a.download=`merchantpulse-${tab}-page-${page}.csv`;a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);});
document.querySelectorAll('[data-tab]').forEach(el=>el.addEventListener('click',()=>{if(meta)change(el.dataset.tab);}));
$('share').addEventListener('click',async()=>{try{await navigator.clipboard.writeText(location.href);$('status').className='';$('status').textContent='Đã sao chép liên kết bộ lọc của máy này.';}catch(_){$('status').className='warning';$('status').textContent='Không thể sao chép tự động. Hãy sao chép địa chỉ hiện tại trên thanh trình duyệt.';}});
window.addEventListener('popstate',()=>{selectedMetric='';stateFromUrl();contextNotice='';const c=screens[tab];$('title').textContent=c.title;$('subtitle').textContent=c.subtitle;$('table-title').textContent=c.table;$('chart-title').textContent=c.chart;document.querySelectorAll('[data-tab]').forEach(el=>{el.classList.toggle('active',el.dataset.tab===tab);el.setAttribute('aria-current',el.dataset.tab===tab?'page':'false');});form();load();});
(async()=>{try{meta=await get('/api/metadata');stateFromUrl();const c=screens[tab];$('title').textContent=c.title;$('subtitle').textContent=c.subtitle;$('table-title').textContent=c.table;$('chart-title').textContent=c.chart;document.querySelectorAll('[data-tab]').forEach(el=>{el.classList.toggle('active',el.dataset.tab===tab);el.setAttribute('aria-current',el.dataset.tab===tab?'page':'false');});form();load();}catch(e){$('status').className='error';$('status').textContent=e.message+' · Khởi động Trino / cài serving view rồi nhấn Tải lại dữ liệu.';}})();
