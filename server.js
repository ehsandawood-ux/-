const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
let Pool = null;

const PORT = process.env.PORT || 3000;
const ROOT = __dirname;
const DATA_FILE = path.join(ROOT, 'data', 'db.json');
const PUBLIC = path.join(ROOT, 'public');
const DATABASE_URL = process.env.DATABASE_URL || '';
let pool = null;

const ROLE_NAMES = {
  admin:'مدير النظام', service_manager:'مدير الصيانة', advisor:'مستشار الخدمة',
  workshop:'مدير الورشة', technician:'فني', accounting:'الحسابات',
  quality:'فحص الجودة', crm:'خدمة الزبائن', marketing:'التسويق'
};
const PERMISSIONS = {
  admin:['*'],
  service_manager:['dashboard','jobs.view','jobs.create','jobs.update','jobs.assign','jobs.finance.view','invoices.view','reports.view','audit.view'],
  advisor:['dashboard','jobs.view','jobs.create','jobs.update','jobs.finance.view','invoices.view','reports.view'],
  workshop:['dashboard','jobs.view','jobs.update','jobs.assign'],
  technician:['dashboard','jobs.view','jobs.update'],
  accounting:['dashboard','jobs.view','jobs.finance.view','invoices.view','invoices.create','invoices.update','reports.view'],
  quality:['dashboard','jobs.view','jobs.update'],
  crm:['dashboard','jobs.view','invoices.view','reports.view'],
  marketing:['dashboard']
};
const statusFlow=['مسجلة','بانتظار الفحص','تحت الفحص','بانتظار موافقة الزبون','تمت الموافقة','بانتظار قطع الغيار','قيد التنفيذ','بانتظار فحص الجودة','لم تجتز الجودة','اجتازت الجودة','عادت إلى الاستقبال','بانتظار الفاتورة','بانتظار الدفع','جاهزة للتسليم','تم التسليم','مغلقة'];
const services=['صيانة سريعة','صيانة عامة','سمكرة','صباغة','فحص مجاني'];

function hash(v){return crypto.createHash('sha256').update(String(v)).digest('hex');}
function now(){return new Date().toISOString();}
function seedUsers(){return [
  {id:1,name:'مدير النظام',username:'admin',password:hash('admin123'),role:'admin'},
  {id:2,name:'مدير الصيانة',username:'manager',password:hash('123456'),role:'service_manager'},
  {id:3,name:'مستشار الخدمة الرئيسي',username:'advisor',password:hash('123456'),role:'advisor'},
  {id:10,name:'مستشار الخدمة 1',username:'advisor1',password:hash('123456'),role:'advisor'},
  {id:11,name:'مستشار الخدمة 2',username:'advisor2',password:hash('123456'),role:'advisor'},
  {id:12,name:'مستشار الخدمة 3',username:'advisor3',password:hash('123456'),role:'advisor'},
  {id:13,name:'مستشار الخدمة 4',username:'advisor4',password:hash('123456'),role:'advisor'},
  {id:4,name:'مدير الورشة',username:'workshop',password:hash('123456'),role:'workshop'},
  {id:5,name:'الفني',username:'technician',password:hash('123456'),role:'technician'},
  {id:6,name:'الحسابات',username:'accounting',password:hash('123456'),role:'accounting'},
  {id:7,name:'فحص الجودة',username:'quality',password:hash('123456'),role:'quality'},
  {id:8,name:'خدمة الزبائن',username:'crm',password:hash('123456'),role:'crm'},
  {id:9,name:'التسويق',username:'marketing',password:hash('123456'),role:'marketing'}
];}
function seed(){return {meta:{nextJob:1001,nextInvoice:5001,nextReceipt:8001},users:seedUsers(),customers:[],vehicles:[],jobs:[],invoices:[],audit:[]};}
function normalize(d){
  d=d&&typeof d==='object'?d:seed();
  d.meta={nextJob:1001,nextInvoice:5001,nextReceipt:8001,...(d.meta||{})};
  d.customers=d.customers||[];d.vehicles=d.vehicles||[];d.jobs=d.jobs||[];d.invoices=d.invoices||[];d.audit=d.audit||[];d.users=d.users||[];
  const existing=new Set((d.users||[]).map(u=>u.username)); for(const u of seedUsers()) if(!existing.has(u.username)) d.users.push(u); for(const u of d.users){if(u.active===undefined)u.active=true;}
  for(const j of d.jobs){j.history=j.history||[];j.notes=j.notes||[];j.assignedTo=j.assignedTo||'';j.estimate=Number(j.estimate||0);j.finance=j.finance||{labor:0,parts:0,additional:0,discount:0,total:0,paid:0,balance:0,paymentMethod:'نقدي',paymentStatus:'غير مفوتر'};}
  return d;
}
function loadLocal(){
  try{return normalize(JSON.parse(fs.readFileSync(DATA_FILE,'utf8')));}catch{return normalize(seed());}
}
async function initStorage(){
  if(!DATABASE_URL){db=loadLocal();fs.mkdirSync(path.dirname(DATA_FILE),{recursive:true});fs.writeFileSync(DATA_FILE,JSON.stringify(db,null,2));console.log('Storage: local JSON (development only)');return;}
  if(!Pool)({Pool}=require('pg'));
  pool=new Pool({connectionString:DATABASE_URL,ssl:DATABASE_URL.includes('localhost')?false:{rejectUnauthorized:false},max:5});
  await pool.query(`CREATE TABLE IF NOT EXISTS app_state (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    data JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  )`);
  const found=await pool.query('SELECT data FROM app_state WHERE id=1');
  if(found.rowCount){db=normalize(found.rows[0].data);await save(db);}
  else{db=loadLocal();await pool.query('INSERT INTO app_state(id,data) VALUES(1,$1::jsonb)',[JSON.stringify(db)]);}
  console.log('Storage: PostgreSQL');
}
async function save(data){
  db=normalize(data);
  if(pool){await pool.query('UPDATE app_state SET data=$1::jsonb, updated_at=NOW() WHERE id=1',[JSON.stringify(db)]);}
  else{fs.mkdirSync(path.dirname(DATA_FILE),{recursive:true});fs.writeFileSync(DATA_FILE,JSON.stringify(db,null,2));}
}
let db=seed(); const sessions=new Map();
let apiQueue=Promise.resolve();
function enqueueApi(task){const run=apiQueue.then(task,task);apiQueue=run.catch(()=>{});return run;}
function send(res,status,data,type='application/json; charset=utf-8'){res.writeHead(status,{'Content-Type':type,'Cache-Control':'no-store'});res.end(type.startsWith('application/json')?JSON.stringify(data):data);}
function body(req){return new Promise((resolve,reject)=>{let d='';req.on('data',c=>{d+=c;if(d.length>2e6)req.destroy();});req.on('end',()=>{try{resolve(d?JSON.parse(d):{});}catch(e){reject(e);}});});}
function cookies(req){return Object.fromEntries((req.headers.cookie||'').split(';').filter(Boolean).map(x=>x.trim().split('=')));}
function auth(req){const uid=sessions.get(cookies(req).sid);return db.users.find(u=>u.id===uid)||null;}
function can(user,perm){const p=PERMISSIONS[user?.role]||[];return p.includes('*')||p.includes(perm);}
async function audit(user,action,entity,id,details={}){db.audit.unshift({id:crypto.randomUUID(),at:now(),user:user?.name||'system',role:user?.role||'',action,entity,entityId:id,details});db.audit=db.audit.slice(0,2000);await save(db);}
function cleanNumber(v){const n=Number(v||0);return Number.isFinite(n)?Math.max(0,n):0;}
function jobById(id){return db.jobs.find(x=>x.id===id);}
function invoiceForJob(jobId){return db.invoices.find(x=>x.jobId===jobId);}
function publicUser(u){return {id:u.id,name:u.name,username:u.username,role:u.role,roleName:ROLE_NAMES[u.role]||u.role,active:u.active!==false,permissions:PERMISSIONS[u.role]||[]};}
function canEditJob(user,j){return user.role!=='advisor'||j.advisorUsername===user.username||(!j.advisorUsername&&j.advisor===user.name);}
function jobView(user,j){return {...j,canEdit:canEditJob(user,j)};}

async function api(req,res,url){
  const user=auth(req);
  if(url.pathname==='/api/login'&&req.method==='POST'){
    const b=await body(req);const u=db.users.find(x=>x.active!==false&&x.username===b.username&&x.password===hash(b.password));
    if(!u)return send(res,401,{error:'اسم المستخدم أو كلمة المرور غير صحيحة'});
    const sid=crypto.randomUUID();sessions.set(sid,u.id);const secure=(req.headers['x-forwarded-proto']==='https')?'; Secure':'';res.setHeader('Set-Cookie',`sid=${sid}; HttpOnly; SameSite=Lax; Path=/${secure}`);return send(res,200,{user:publicUser(u)});
  }
  if(url.pathname==='/api/logout'&&req.method==='POST'){sessions.delete(cookies(req).sid);res.setHeader('Set-Cookie','sid=; Max-Age=0; Path=/');return send(res,200,{ok:true});}
  if(!user)return send(res,401,{error:'غير مسجل الدخول'});
  if(url.pathname==='/api/me')return send(res,200,{user:publicUser(user)});
  if(url.pathname==='/api/config')return send(res,200,{services,statusFlow,roleNames:ROLE_NAMES,permissions:PERMISSIONS[user.role]||[],staff:db.users.map(publicUser)});
  if(url.pathname==='/api/users'&&req.method==='GET'){
    if(user.role!=='admin')return send(res,403,{error:'إدارة الحسابات متاحة لمدير النظام فقط'});
    return send(res,200,{users:db.users.map(publicUser),roles:ROLE_NAMES});
  }
  if(url.pathname==='/api/users'&&req.method==='POST'){
    if(user.role!=='admin')return send(res,403,{error:'إدارة الحسابات متاحة لمدير النظام فقط'});
    const b=await body(req),name=String(b.name||'').trim(),username=String(b.username||'').trim(),password=String(b.password||''),role=String(b.role||'');
    if(!name||!username||!password||!ROLE_NAMES[role])return send(res,400,{error:'أكمل الاسم واسم الدخول وكلمة المرور والدور'});
    if(password.length<6)return send(res,400,{error:'كلمة المرور يجب ألا تقل عن 6 أحرف'});
    if(db.users.some(x=>x.username.toLowerCase()===username.toLowerCase()))return send(res,409,{error:'اسم المستخدم مستخدم مسبقاً'});
    const id=Math.max(0,...db.users.map(x=>Number(x.id)||0))+1;
    const created={id,name,username,password:hash(password),role,active:b.active!==false,createdAt:now(),createdBy:user.name};db.users.push(created);await audit(user,'إنشاء حساب','مستخدم',id,{name,username,role});return send(res,201,{user:publicUser(created)});
  }
  const userMatch=url.pathname.match(/^\/api\/users\/([^/]+)$/);
  if(userMatch&&req.method==='PUT'){
    if(user.role!=='admin')return send(res,403,{error:'إدارة الحسابات متاحة لمدير النظام فقط'});
    const target=db.users.find(x=>String(x.id)===userMatch[1]);if(!target)return send(res,404,{error:'الحساب غير موجود'});
    const b=await body(req),before={name:target.name,username:target.username,role:target.role,active:target.active!==false};
    if(b.name!==undefined){const name=String(b.name).trim();if(!name)return send(res,400,{error:'الاسم لا يمكن أن يكون فارغاً'});target.name=name;}
    if(b.username!==undefined){const username=String(b.username).trim();if(!username)return send(res,400,{error:'اسم المستخدم لا يمكن أن يكون فارغاً'});if(db.users.some(x=>x.id!==target.id&&x.username.toLowerCase()===username.toLowerCase()))return send(res,409,{error:'اسم المستخدم مستخدم مسبقاً'});target.username=username;}
    if(b.role!==undefined){if(!ROLE_NAMES[b.role])return send(res,400,{error:'الدور غير صحيح'});target.role=b.role;}
    if(b.active!==undefined){if(target.id===user.id&&b.active===false)return send(res,400,{error:'لا يمكنك إيقاف حسابك الحالي'});target.active=!!b.active;}
    if(b.password){const password=String(b.password);if(password.length<6)return send(res,400,{error:'كلمة المرور يجب ألا تقل عن 6 أحرف'});target.password=hash(password);target.passwordChangedAt=now();}
    if(target.role!=='admin'&&before.role==='admin'){
      const activeAdmins=db.users.filter(x=>x.id!==target.id&&x.role==='admin'&&x.active!==false).length;
      if(activeAdmins===0){Object.assign(target,before);return send(res,400,{error:'يجب إبقاء مدير نظام فعال واحد على الأقل'});}
    }
    target.updatedAt=now();target.updatedBy=user.name;await audit(user,'تعديل حساب','مستخدم',target.id,{before,after:{name:target.name,username:target.username,role:target.role,active:target.active!==false},passwordChanged:!!b.password});return send(res,200,{user:publicUser(target)});
  }
  if(url.pathname==='/api/dashboard'){
    if(!can(user,'dashboard'))return send(res,403,{error:'غير مخول'});
    const nowDate=new Date(),today=nowDate.toISOString().slice(0,10),month=today.slice(0,7);
    const closedStatuses=['تم التسليم','مغلقة'];
    const open=db.jobs.filter(j=>!closedStatuses.includes(j.status));
    const delayed=open.filter(j=>j.promisedDate&&new Date(j.promisedDate)<nowDate);
    const todayJobs=db.jobs.filter(j=>String(j.createdAt||'').slice(0,10)===today);
    const deliveredToday=db.jobs.filter(j=>closedStatuses.includes(j.status)&&String(j.updatedAt||j.createdAt||'').slice(0,10)===today);
    const paidToday=db.invoices.filter(i=>String(i.updatedAt||i.createdAt||'').slice(0,10)===today).reduce((s,i)=>s+cleanNumber(i.paid),0);
    const paidMonth=db.invoices.filter(i=>String(i.updatedAt||i.createdAt||'').slice(0,7)===month).reduce((s,i)=>s+cleanNumber(i.paid),0);
    const balance=db.invoices.reduce((s,i)=>s+cleanNumber(i.balance),0);
    const statusCounts=statusFlow.map(name=>({name,count:open.filter(j=>j.status===name).length})).filter(x=>x.count>0);
    const workshopStatuses=['بانتظار الفحص','تحت الفحص','تمت الموافقة','قيد التنفيذ','بانتظار فحص الجودة','لم تجتز الجودة','اجتازت الجودة'];
    const inWorkshop=open.filter(j=>workshopStatuses.includes(j.status));
    const activeCars=open.slice().sort((a,b)=>new Date(a.promisedDate||'2999-12-31')-new Date(b.promisedDate||'2999-12-31')).slice(0,15).map(j=>({...jobView(user,j),delayed:!!(j.promisedDate&&new Date(j.promisedDate)<nowDate),delayMinutes:j.promisedDate?Math.max(0,Math.floor((nowDate-new Date(j.promisedDate))/60000)):0}));
    const movements=[];for(const j of db.jobs){for(const h of (j.history||[])){movements.push({jobId:j.id,number:j.number,customerName:j.customerName,vehicle:`${j.brand||''} ${j.model||''}`.trim(),status:h.status,by:h.by,at:h.at,note:h.note||''});}}
    movements.sort((a,b)=>new Date(b.at)-new Date(a.at));
    const advisorStats=db.users.filter(u=>u.role==='advisor'&&u.active!==false).map(u=>({name:u.name,open:open.filter(j=>j.advisorUserId===u.id||j.advisorUsername===u.username||j.advisor===u.name).length,today:todayJobs.filter(j=>j.advisorUserId===u.id||j.advisorUsername===u.username||j.advisor===u.name).length}));
    return send(res,200,{
      cards:{today:todayJobs.length,open:open.length,inWorkshop:inWorkshop.length,ready:open.filter(j=>j.status==='جاهزة للتسليم').length,delayed:delayed.length,deliveredToday:deliveredToday.length,waitingApproval:open.filter(j=>j.status==='بانتظار موافقة الزبون').length,waitingParts:open.filter(j=>j.status==='بانتظار قطع الغيار').length,paidToday,paidMonth,balance},
      statusCounts,activeCars,delayedCars:activeCars.filter(j=>j.delayed),recentMovements:movements.slice(0,18),advisorStats,
      byService:services.map(name=>({name,count:open.filter(j=>j.serviceType===name).length}))
    });
  }
  if(url.pathname==='/api/reports'&&req.method==='GET'){
    if(!can(user,'reports.view'))return send(res,403,{error:'لا تملك صلاحية مشاهدة التقارير'});
    const from=url.searchParams.get('from')||'';
    const to=url.searchParams.get('to')||'';
    const serviceType=url.searchParams.get('serviceType')||'';
    const status=url.searchParams.get('status')||'';
    const responsible=url.searchParams.get('responsible')||'';
    const start=from?new Date(from+'T00:00:00'):null;
    const end=to?new Date(to+'T23:59:59.999'):null;
    const rows=db.jobs.filter(j=>{
      const created=new Date(j.createdAt);
      if(start&&created<start)return false;if(end&&created>end)return false;
      if(serviceType&&j.serviceType!==serviceType)return false;
      if(status&&j.status!==status)return false;
      if(responsible&&!String(j.assignedTo||j.advisor||'').includes(responsible))return false;
      return true;
    }).map(j=>{const i=invoiceForJob(j.id);return {...j,invoice:i||null,total:i?cleanNumber(i.total):cleanNumber(j.finance?.total||j.estimate),paid:i?cleanNumber(i.paid):cleanNumber(j.finance?.paid),balance:i?cleanNumber(i.balance):cleanNumber(j.finance?.balance),paymentMethod:i?.paymentMethod||j.finance?.paymentMethod||'',invoiceStatus:i?.status||j.finance?.paymentStatus||'غير مفوتر'};});
    const totalSales=rows.reduce((s,r)=>s+r.total,0),totalPaid=rows.reduce((s,r)=>s+r.paid,0),totalBalance=rows.reduce((s,r)=>s+r.balance,0);
    const delivered=rows.filter(r=>['تم التسليم','مغلقة'].includes(r.status)).length;
    const open=rows.length-delivered;
    const delayed=rows.filter(r=>!['تم التسليم','مغلقة'].includes(r.status)&&r.promisedDate&&new Date(r.promisedDate)<new Date()).length;
    const avgInvoice=rows.length?totalSales/rows.length:0;
    const byService=services.map(name=>({name,count:rows.filter(r=>r.serviceType===name).length,total:rows.filter(r=>r.serviceType===name).reduce((s,r)=>s+r.total,0)}));
    return send(res,200,{filters:{from,to,serviceType,status,responsible},summary:{count:rows.length,delivered,open,delayed,totalSales,totalPaid,totalBalance,avgInvoice},byService,rows});
  }
  if(url.pathname==='/api/jobs'&&req.method==='GET'){
    if(!can(user,'jobs.view'))return send(res,403,{error:'لا تملك صلاحية مشاهدة أوامر العمل'});
    return send(res,200,{jobs:db.jobs.map(j=>jobView(user,j))});
  }
  if(url.pathname==='/api/jobs'&&req.method==='POST'){
    if(!can(user,'jobs.create'))return send(res,403,{error:'لا تملك صلاحية إنشاء أمر عمل'});
    const b=await body(req);if(!b.customerName||!b.phone||!b.brand||!b.model||!b.serviceType||!b.promisedDate)return send(res,400,{error:'أكمل الحقول الأساسية وحدد موعد التسليم المتوقع'});
    let customer=db.customers.find(c=>c.phone===b.phone);if(!customer){customer={id:crypto.randomUUID(),name:b.customerName,phone:b.phone,altPhone:b.altPhone||'',address:b.address||'',createdAt:now()};db.customers.push(customer);}else{customer.name=b.customerName;customer.address=b.address||customer.address;customer.altPhone=b.altPhone||customer.altPhone;}
    let vehicle=db.vehicles.find(v=>(b.vin&&v.vin===b.vin)||(b.plate&&v.plate===b.plate));if(!vehicle){vehicle={id:crypto.randomUUID(),customerId:customer.id,brand:b.brand,model:b.model,year:b.year||'',plate:b.plate||'',vin:b.vin||'',color:b.color||'',createdAt:now()};db.vehicles.push(vehicle);}else{Object.assign(vehicle,{brand:b.brand,model:b.model,year:b.year||vehicle.year,plate:b.plate||vehicle.plate,vin:b.vin||vehicle.vin,color:b.color||vehicle.color});}
    const num=`JC-${new Date().getFullYear()}-${String(db.meta.nextJob++).padStart(5,'0')}`;
    const job={id:crypto.randomUUID(),number:num,customerId:customer.id,vehicleId:vehicle.id,customerName:customer.name,phone:customer.phone,altPhone:customer.altPhone,address:customer.address,brand:vehicle.brand,model:vehicle.model,year:vehicle.year,plate:vehicle.plate,vin:vehicle.vin,color:vehicle.color,mileage:b.mileage||'',fuel:b.fuel||'',serviceType:b.serviceType,complaint:b.complaint||'',advisor:user.name,advisorUsername:user.username,advisorUserId:user.id,assignedTo:'',status:'مسجلة',promisedDate:b.promisedDate||'',estimate:cleanNumber(b.estimate),approved:false,notes:[],history:[{status:'مسجلة',at:now(),by:user.name,note:'إنشاء أمر العمل'}],finance:{labor:0,parts:0,additional:0,discount:0,total:0,paid:0,balance:0,paymentMethod:'نقدي',paymentStatus:'غير مفوتر'},createdAt:now(),updatedAt:now()};
    db.jobs.unshift(job);await audit(user,'إنشاء','أمر عمل',job.id,{number:num});return send(res,201,{job:jobView(user,job)});
  }
  const jobMatch=url.pathname.match(/^\/api\/jobs\/([^/]+)$/);
  if(jobMatch&&req.method==='GET'){
    if(!can(user,'jobs.view'))return send(res,403,{error:'غير مخول'});const j=jobById(jobMatch[1]);return j?send(res,200,{job:jobView(user,j),invoice:invoiceForJob(j.id)||null}):send(res,404,{error:'غير موجود'});
  }
  if(jobMatch&&req.method==='PUT'){
    if(!can(user,'jobs.update'))return send(res,403,{error:'لا تملك صلاحية تحديث أمر العمل'});
    const j=jobById(jobMatch[1]);if(!j)return send(res,404,{error:'غير موجود'});
    if(!canEditJob(user,j))return send(res,403,{error:'لا يمكنك تعديل أمر عمل تابع لمستشار خدمة آخر'});
    const b=await body(req);const previousStatus=j.status;
    if(b.status&&b.status!==j.status){
      if(user.role==='technician'&&!['تحت الفحص','قيد التنفيذ','بانتظار فحص الجودة'].includes(b.status))return send(res,403,{error:'الفني يستطيع تحديث مراحل العمل الفنية فقط'});
      if(user.role==='quality'&&!['لم تجتز الجودة','اجتازت الجودة'].includes(b.status))return send(res,403,{error:'مسؤول الجودة يستطيع تسجيل نتيجة الجودة فقط'});
      j.status=b.status;j.history.unshift({status:b.status,from:previousStatus,at:now(),by:user.name,note:b.note||''});
    }
    if(b.assignedTo!==undefined){if(!can(user,'jobs.assign'))return send(res,403,{error:'لا تملك صلاحية تعيين المسؤول'});j.assignedTo=b.assignedTo;}
    if(b.promisedDate!==undefined)j.promisedDate=b.promisedDate;
    if(b.estimate!==undefined)j.estimate=cleanNumber(b.estimate);
    if(b.complaint!==undefined&&['admin','service_manager','advisor'].includes(user.role))j.complaint=b.complaint;
    if(b.approved!==undefined&&['admin','service_manager','advisor'].includes(user.role))j.approved=!!b.approved;
    if(b.note)j.notes.unshift({text:b.note,at:now(),by:user.name});j.updatedAt=now();await audit(user,'تعديل','أمر عمل',j.id,{number:j.number,status:j.status});return send(res,200,{job:jobView(user,j)});
  }
  if(url.pathname==='/api/invoices'&&req.method==='GET'){
    if(!can(user,'invoices.view'))return send(res,403,{error:'لا تملك صلاحية مشاهدة الفواتير'});return send(res,200,{invoices:db.invoices});
  }
  if(url.pathname==='/api/invoices'&&req.method==='POST'){
    if(!can(user,'invoices.create'))return send(res,403,{error:'لا تملك صلاحية إصدار فاتورة'});
    const b=await body(req),j=jobById(b.jobId);if(!j)return send(res,404,{error:'أمر العمل غير موجود'});if(invoiceForJob(j.id))return send(res,409,{error:'تم إصدار فاتورة لهذا الأمر مسبقاً'});
    const labor=cleanNumber(b.labor),parts=cleanNumber(b.parts),additional=cleanNumber(b.additional),discount=cleanNumber(b.discount),total=Math.max(0,labor+parts+additional-discount),paid=Math.min(cleanNumber(b.paid),total),balance=Math.max(0,total-paid);
    const inv={id:crypto.randomUUID(),number:`INV-${String(db.meta.nextInvoice++).padStart(6,'0')}`,receiptNumber:paid>0?`RC-${String(db.meta.nextReceipt++).padStart(6,'0')}`:'',jobId:j.id,jobNumber:j.number,customerName:j.customerName,phone:j.phone,vehicle:`${j.brand} ${j.model}`,plate:j.plate,vin:j.vin,labor,parts,additional,discount,total,paid,balance,status:balance===0?'مدفوعة':paid>0?'مدفوعة جزئياً':'غير مدفوعة',paymentMethod:b.paymentMethod||'نقدي',notes:b.notes||'',createdAt:now(),createdBy:user.name};
    db.invoices.unshift(inv);j.finance={labor,parts,additional,discount,total,paid,balance,paymentMethod:inv.paymentMethod,paymentStatus:inv.status,invoiceNumber:inv.number};j.status=balance===0?'جاهزة للتسليم':'بانتظار الدفع';j.history.unshift({status:j.status,at:now(),by:user.name,note:`إصدار الفاتورة ${inv.number}`});await audit(user,'إنشاء','فاتورة',inv.id,{number:inv.number,total,paid,balance});return send(res,201,{invoice:inv});
  }
  const invMatch=url.pathname.match(/^\/api\/invoices\/([^/]+)$/);
  if(invMatch&&req.method==='GET'){
    if(!can(user,'invoices.view'))return send(res,403,{error:'غير مخول'});const i=db.invoices.find(x=>x.id===invMatch[1]);return i?send(res,200,{invoice:i,job:jobById(i.jobId)}):send(res,404,{error:'غير موجود'});
  }
  if(invMatch&&req.method==='PUT'){
    if(!can(user,'invoices.update'))return send(res,403,{error:'لا تملك صلاحية تسجيل الدفعات'});const i=db.invoices.find(x=>x.id===invMatch[1]);if(!i)return send(res,404,{error:'غير موجود'});const b=await body(req),extra=cleanNumber(b.payment),newPaid=Math.min(i.total,i.paid+extra);i.paid=newPaid;i.balance=Math.max(0,i.total-newPaid);i.status=i.balance===0?'مدفوعة':i.paid>0?'مدفوعة جزئياً':'غير مدفوعة';i.paymentMethod=b.paymentMethod||i.paymentMethod;if(extra>0)i.receiptNumber=`RC-${String(db.meta.nextReceipt++).padStart(6,'0')}`;const j=jobById(i.jobId);if(j){j.finance={...j.finance,paid:i.paid,balance:i.balance,paymentStatus:i.status,paymentMethod:i.paymentMethod};j.status=i.balance===0?'جاهزة للتسليم':'بانتظار الدفع';j.history.unshift({status:j.status,at:now(),by:user.name,note:`تسجيل دفعة ${extra} IQD`});}await audit(user,'تسجيل دفعة','فاتورة',i.id,{payment:extra,paid:i.paid,balance:i.balance});return send(res,200,{invoice:i});
  }
  if(url.pathname==='/api/audit'&&req.method==='GET'){if(!can(user,'audit.view'))return send(res,403,{error:'غير مخول'});return send(res,200,{audit:db.audit});}
  send(res,404,{error:'المسار غير موجود'});
}
function staticFile(req,res,url){let p=url.pathname==='/'?'/index.html':url.pathname;p=path.normalize(p).replace(/^\.\.(\/|\\)/,'');const f=path.join(PUBLIC,p);if(!f.startsWith(PUBLIC)||!fs.existsSync(f)||fs.statSync(f).isDirectory())return send(res,404,'Not found','text/plain; charset=utf-8');const ext=path.extname(f),types={'.html':'text/html; charset=utf-8','.js':'text/javascript; charset=utf-8','.css':'text/css; charset=utf-8','.svg':'image/svg+xml','.jpeg':'image/jpeg','.jpg':'image/jpeg','.png':'image/png','.ico':'image/x-icon'};send(res,200,fs.readFileSync(f),types[ext]||'application/octet-stream');}
initStorage().then(()=>{http.createServer((req,res)=>{const url=new URL(req.url,`http://${req.headers.host}`);if(url.pathname.startsWith('/api/'))enqueueApi(()=>api(req,res,url)).catch(e=>{console.error(e);if(!res.headersSent)send(res,500,{error:'حدث خطأ داخلي: '+e.message});});else staticFile(req,res,url);}).listen(PORT,'0.0.0.0',()=>console.log(`Service system V6.3: http://0.0.0.0:${PORT}`));}).catch(e=>{console.error('Startup failed:',e);process.exit(1);});
