const B='http://127.0.0.1:5099'; let fails=0;
const ok=(name,cond,extra='')=>{ if(!cond)fails++; console.log((cond?'PASS ':'FAIL ')+name+(cond?'':' '+extra)); };
const req=async(t,m,p,b)=>{const r=await fetch(B+p,{method:m,headers:{'Content-Type':'application/json',...(t&&{Authorization:'Bearer '+t})},body:b&&JSON.stringify(b),redirect:'manual'});let j={};try{j=await r.json()}catch{}return{s:r.status,j};};
const login=async e=>(await req(null,'POST','/login',{email:e,password:'secret123'})).j;
(async()=>{
 const wl=await login('wh@a.com'); ok('warehouse login lands on warehouse',/warehouse/.test(wl.redirectTo),JSON.stringify(wl).slice(0,200));
 const w=wl.token, a=(await login('admin@a.com')).token, c=(await login('cash@a.com')).token, co=(await login('co@a.com')).token;
 const view=async()=>(await req(w,'GET','/api/warehouse/overview')).j;
const items=async q=>(await req(w,'GET','/api/warehouse/items/search?q='+encodeURIComponent(q))).j.items||[];
 let v=await view(); const p=(await items('5000111')).find(x=>x.barcode==='5000111'); ok('search finds the product',!!p,JSON.stringify(v).slice(0,200));
 const get=async()=>(await items(p.barcode)).find(x=>x.id===p.id);
 let r=await req(w,'POST','/api/warehouse/receive',{invoice:'INV1',items:[{id:p.id,qty:100,expiry:'2027-06-01',batch:'B1'}]}); ok('receive 100',r.s===200,JSON.stringify(r));
 let x=await get(); ok('warehouse 100, shop unchanged',x.warehouse===100&&x.shop===p.shop,JSON.stringify(x));
 for (const [n,q] of [['zero',0],['negative',-5],['fraction',1.5],['huge',1e9],['text','abc']]) { r=await req(w,'POST','/api/warehouse/receive',{items:[{id:p.id,qty:q}]}); ok('receive rejects '+n,r.s===400,r.s); }
 r=await req(w,'POST','/api/warehouse/receive',{items:[{id:p.id,qty:5},{id:999999,qty:1}]}); x=await get(); ok('bad second line rolls back the first',r.s===404&&x.warehouse===100,r.s+' '+x.warehouse);
 r=await req(w,'POST','/api/warehouse/send',{items:[{id:p.id,qty:101}]}); ok('cannot send more than held',r.s===409,JSON.stringify(r));
 const burst=await Promise.all(Array.from({length:8},()=>req(w,'POST','/api/warehouse/send',{items:[{id:p.id,qty:30}]})));
 x=await get(); ok('8 simultaneous sends of 30 from 100: only 3 succeed',burst.filter(b=>b.s===200).length===3&&x.warehouse===10,burst.map(b=>b.s)+' left '+x.warehouse);
 v=await view(); const ids=v.transfers.filter(t=>t.status==='In Transit').map(t=>t.id);
 r=await req(w,'POST',`/api/warehouse/deliveries/${ids[0]}/receive`,{}); ok('warehouse staff cannot confirm own delivery',r.s===403,r.s);
 const twice=await Promise.all([1,2,3].map(()=>req(a,'POST',`/api/warehouse/deliveries/${ids[0]}/receive`,{})));
 x=await get(); ok('delivery confirmed once only',twice.filter(b=>b.s===200).length===1&&x.shop===p.shop+30,twice.map(b=>b.s)+' shop '+x.shop);
 r=await req(w,'POST',`/api/warehouse/deliveries/${ids[1]}/cancel`,{}); x=await get(); ok('cancel returns stock',r.s===200&&x.warehouse===40,r.s+' '+x.warehouse);
 r=await req(w,'POST','/api/warehouse/count',{id:p.id,counted:35}); ok('count difference needs a reason',r.s===400,r.s);
 r=await req(w,'POST','/api/warehouse/count',{id:p.id,counted:35,reason:'damaged'}); x=await get(); ok('count sets warehouse stock',r.s===200&&x.warehouse===35,JSON.stringify(r));
 r=await req(w,'PUT','/api/warehouse/items/'+p.id,{name:'Milk Tin',category:'C',selling_unit:'Tin',packaging_unit:'Box',conversion_rate:24,reorder_level:15,price:0,cost_price:0});
 const full=(await req(a,'GET','/api/products/barcode/5000111')).j; const list=(await req(a,'GET','/api/products?limit=all')).j; const row=(list.data||list.products||list).find(z=>z.id===p.id);
 ok('item edit cannot change price',r.s===200&&Number(row.price)===10,r.s+' '+row.price);
 r=await req(w,'GET','/api/warehouse/history'); ok('history records moves',r.s===200&&r.j.length>=6,r.s+' '+(r.j.length||JSON.stringify(r.j)));
 for (const path of ['/api/users','/api/customers','/api/settings','/api/products','/api/ceo/financials','/api/transactions/1','/api/activity','/api/company/dashboard']) { r=await req(w,'GET',path); if(r.s!==404) ok('warehouse blocked from '+path,r.s===403,r.s); }
 for (const [m,path] of [['POST','/api/transactions'],['POST','/api/users'],['POST','/api/products'],['POST','/api/settings'],['POST','/api/shifts/open']]) { r=await req(w,m,path,{}); ok('warehouse blocked from '+m+' '+path,r.s===403,r.s); }
 for (const [who,t] of [['cashier',c],['company',co],['nobody',null]]) { r=await req(t,'GET','/api/warehouse/overview'); ok(who+' cannot see warehouse',[401,403].includes(r.s),r.s); r=await req(t,'POST','/api/warehouse/receive',{items:[{id:p.id,qty:1}]}); ok(who+' cannot receive',[401,403].includes(r.s),r.s); }
 r=await req(w,'POST','/api/warehouse/receive',{items:[{id:"1 OR 1=1",qty:1}],invoice:"'; DROP TABLE products;--"}); ok('injection text is harmless',(await req(w,'GET','/api/warehouse/stock?limit=25000')).j.total>10,r.s);
 const before=(await get()).shop;
 await req(c,'POST','/api/shifts/open',{startCash:0});
 r=await req(c,'POST','/api/transactions',{items:[{id:p.id,qty:2}],total:20,paymentMethod:'cash',status:'completed'}); x=await get(); ok('a till sale lowers shop stock only',r.s===200&&x.shop===before-2&&x.warehouse===(await get()).warehouse,JSON.stringify(r.j)+' '+x.shop);
 // New items on the warehouse list
 r=await req(w,'POST','/api/warehouse/items',{name:'Gift Bag Large',barcode:'7770001',category:'Gifts',qty:12,batch:'GB1',price:99,cost:40}); let ni=(await items('7770001')).find(z=>z.barcode==='7770001');
 ok('warehouse adds a new item with opening stock',r.s===200&&ni&&ni.warehouse===12,JSON.stringify(r.j));
 ok('warehouse cannot set its price',ni&&ni.needs_price===true&&r.j.needs_price===true,JSON.stringify(ni));
 r=await req(w,'POST','/api/warehouse/items',{name:'Another',barcode:'7770001'}); ok('a barcode already on the list is refused',r.s===409,r.s+' '+JSON.stringify(r.j));
 r=await req(w,'POST','/api/warehouse/items',{name:'No Code Item'}); ok('blank barcode gets one made',r.s===200&&/^NTS\d{7}$/.test(r.j.barcode),JSON.stringify(r.j));
 r=await req(w,'POST','/api/warehouse/items',{name:''}); ok('name is required',r.s===400,r.s);
 r=await req(a,'POST','/api/warehouse/items',{name:'Priced Item',barcode:'7770002',price:12.5,cost:8}); ni=(await items('7770002')).find(z=>z.barcode==='7770002');
 ok('a manager can price a new item',r.s===200&&ni&&ni.needs_price===false,JSON.stringify(r.j));
 r=await req(c,'POST','/api/warehouse/items',{name:'Sneaky',barcode:'7770003'}); ok('cashier cannot add warehouse items',[401,403].includes(r.s),r.s);
 r=await req(w,'GET','/api/warehouse/history'); ok('opening stock is in the history',r.j.some(h=>h.product==='Gift Bag Large'&&h.action_type==='Goods received'),JSON.stringify(r.j.slice(0,2)));
 // Paging, search and summary: the page asks for one screenful at a time
 r=await req(w,'GET','/api/warehouse/overview'); ok('overview sends no product list', r.j.products===undefined && r.j.summary && typeof r.j.summary.units==='number', JSON.stringify(Object.keys(r.j)));
 r=await req(w,'GET','/api/warehouse/stock?limit=2&page=1'); ok('stock page holds 2 items', r.s===200 && r.j.rows.length===2 && r.j.pages>=2 && r.j.total>=r.j.rows.length, r.s+' '+JSON.stringify({t:r.j.total,p:r.j.pages}));
 const pg2=await req(w,'GET','/api/warehouse/stock?limit=2&page=2'); ok('page 2 is different from page 1', pg2.j.rows[0] && pg2.j.rows[0].id!==r.j.rows[0].id);
 r=await req(w,'GET','/api/warehouse/stock?filter=restock&limit=500'); ok('restock filter only returns items the shop needs', r.j.rows.every(x=>x.shop<=x.reorder_level), JSON.stringify(r.j.rows.filter(x=>x.shop>x.reorder_level).slice(0,1)));
 r=await req(w,'GET','/api/warehouse/stock?filter=low&limit=500'); ok('low filter only returns items low in the warehouse', r.j.rows.every(x=>x.warehouse<=x.reorder_level));
 r=await req(w,'GET','/api/warehouse/stock?q=5000111&limit=50'); ok('search by barcode in the stock list', r.j.rows.some(x=>x.barcode==='5000111'));
 r=await req(w,'GET','/api/warehouse/items/search?q='); ok('empty search returns nothing', r.j.items.length===0);
 r=await req(w,'GET','/api/warehouse/items/search?q=7770001'); ok('exact barcode comes first', r.j.items[0] && r.j.items[0].barcode==='7770001', JSON.stringify(r.j.items[0]));
 const sm=await req(w,'GET','/api/warehouse/summary'); ok('summary counts', typeof sm.j.units==='number'&&typeof sm.j.restock==='number'&&typeof sm.j.low==='number', JSON.stringify(sm.j));
 r=await req(w,'GET','/api/warehouse/history?limit=3&offset=0'); ok('history pages', r.j.length===3, r.j.length);
 r=await req(c,'GET','/api/warehouse/stock'); ok('cashier cannot read the stock list', [401,403].includes(r.s), r.s);
 console.log('failures',fails);
})();
