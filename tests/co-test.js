const B='http://127.0.0.1:5099'; let fails=0;
const ok=(n,c,x='')=>{if(!c)fails++;console.log((c?'PASS ':'FAIL ')+n+(c?'':' '+String(x).slice(0,220)));};
const req=async(t,m,p,b,h={})=>{const r=await fetch(B+p,{method:m,headers:{'Content-Type':'application/json',...(t&&{Authorization:'Bearer '+t}),...h},body:b&&JSON.stringify(b)});return{s:r.status,j:await r.json().catch(()=>({}))};};
const login=async e=>(await req(null,'POST','/login',{email:e,password:'secret123'})).j.token;
(async()=>{
 const a=await login('admin@a.com'),c=await login('cash@a.com'),x=await login('co@a.com'),y=await login('co2@a.com'),w=await login('wh@a.com');
 const acc=(await req(a,'GET','/api/company-admin/accounts')).j; const ax=acc.find(z=>z.email==='co@a.com'); ok('manager lists accounts',!!ax,JSON.stringify(acc));
 let cat=(await req(x,'GET','/api/products/full?limit=all')).j; cat=cat.data||cat.products||cat; const p=cat.find(z=>z.barcode==='5000111');
 ok('company catalogue has no costs or stock by location',p&&!('cost_price'in p)&&!('stock_levels'in p),JSON.stringify(p));
 let r=await req(x,'PUT',`/api/company/prices/${p.id}`,{price:8}); ok('business portal sets price',r.s===200,JSON.stringify(r));
 const priceFor=async t=>{let l=(await req(t,'GET','/api/products/full?limit=all')).j;l=l.data||l.products||l;return Number(l.find(z=>z.id===p.id).price)};
 ok('company sees own price 8',await priceFor(x)===8); ok('other company sees shop price',await priceFor(y)===10); ok('shop price unchanged',await priceFor(c)===10);
 const sale=(t,o={})=>req(t,'POST','/api/company/quick-sale',{items:[{product_id:p.id,quantity:2}],total:16,payment_method:'Cash',customer_name:'<img src=x>Ama',...o});
 r=await sale(x,{total:0.02}); ok('total must match the lines',r.s===422,JSON.stringify(r));
 for (const q of [-5,0,1.5]) { r=await req(x,'POST','/api/company/quick-sale',{items:[{product_id:p.id,quantity:q}],total:8*q,payment_method:'Cash'}); ok('quantity '+q+' refused',r.s===400,r.s); }
 const shop=async()=>(await req(a,'GET','/api/warehouse/items/search?q='+encodeURIComponent(p.barcode))).j.items.find(z=>z.id===p.id).shop;
 const before=await shop(); r=await sale(x); ok('paid sale at company price',r.s===200&&r.j.total===16,JSON.stringify(r)); const inv=r.j.id;
 ok('shop stock reduced by 2',await shop()===before-2);
 r=await sale(x,{type:'proforma',skip_stock:true}); ok('quote created',r.s===200,JSON.stringify(r)); const q=r.j.id; ok('quote leaves stock alone',await shop()===before-2);
 await req(x,'PUT',`/api/company/prices/${p.id}`,{price:9});
 r=await sale(x,{proforma_id:q}); ok('quoted price is honoured after a price change',r.s===200&&r.j.total===16,JSON.stringify(r));
 r=await sale(x,{proforma_id:q}); ok('a quote cannot be used twice',r.s===409,r.s);
 for (const [m,path,body] of [['GET',`/api/company/sales-invoices/${inv}`],['GET',`/api/company/proforma-invoices/${q}`],['POST',`/api/company/proforma-invoices/${q}/send`,{}],['POST',`/api/company/sales-invoices/${inv}/payment`,{amount:1}]]) { r=await req(y,m,path,body); ok('other company blocked: '+m+' '+path,r.s===404,r.s+JSON.stringify(r.j)); }
 r=await sale(y,{total:20,proforma_id:q}); ok('other company cannot use the quote',r.s===404,r.s);
 for (const path of ['sales-invoices','proforma-invoices','transactions']) { r=await req(y,'GET','/api/company/'+path); ok('other company list is empty: '+path,r.s===200&&r.j.length===0,JSON.stringify(r)); }
r=await req(y,'GET','/api/company/proforma-invoices?limit=5&page=1&status=Expired&search=x&from=2026-01-01&to=2026-12-31&key=total_amount&dir=asc'); ok('paged proforma list with filters, sort and totals', r.s===200&&r.j.total===0&&Array.isArray(r.j.rows)&&r.j.summary&&Array.isArray(r.j.choices));
r=await req(y,'GET','/api/company/transactions?limit=5&page=1&type=x&key=amount&dir=desc'); ok('paged transactions list with totals', r.s===200&&r.j.total===0&&Array.isArray(r.j.rows)&&r.j.summary&&Array.isArray(r.j.choices));
 r=await req(x,'GET','/api/company/sales-invoices/'+inv); ok('name has no markup',!/[<>]/.test(r.j.client_name),r.j.client_name);
 r=await req(x,'GET','/api/customers'); ok('shop customer list closed to companies',r.s===403,r.s);
 r=await req(x,'GET','/api/company/customers'); ok('no linked accounts yet',r.s===200&&r.j.length===0,JSON.stringify(r));
 const cu=(await req(a,'GET',`/api/company-admin/${ax.id}/customers`)).j; const mine=cu.find(z=>z.name==='Acme credit'), other=cu.find(z=>z.name==='Shop regular');
 r=await sale(x,{payment_method:'credit',customer_id:other.id,total:18}); ok('cannot buy on someone else\'s credit',r.s===403,r.s+JSON.stringify(r.j));
 await req(a,'PUT',`/api/company-admin/${ax.id}/customers/${mine.id}`,{linked:true});
 r=await sale(x,{payment_method:'credit',customer_id:mine.id,total:18}); ok('credit sale on linked account',r.s===200,JSON.stringify(r)); const cinv=r.j.id;
 r=await req(x,'GET','/api/company/customers'); ok('sees only its account',r.j.length===1&&Number(r.j[0].current_balance)===18,JSON.stringify(r.j));
 r=await req(x,'GET','/api/company/dashboard'); ok('dashboard shows own debt only',r.s===200&&r.j.totalCreditOwed===18,JSON.stringify(r.j).slice(0,200));
 for (const amt of [-5,0,999]) { r=await req(x,'POST',`/api/company/sales-invoices/${cinv}/payment`,{amount:amt}); ok('payment '+amt+' refused',r.s===400,r.s); }
 r=await req(x,'POST','/api/company/settings',{storeName:'Acme Ltd',bankName:'GCB',credit_auth_code:'x'}); const st=(await req(x,'GET','/api/company/settings')).j; const shopSet=(await req(a,'GET','/api/settings')).j;
 ok('company settings are its own',r.s===200&&st.bank_name==='GCB'&&shopSet.bank_name!=='GCB'&&!('credit_auth_code'in st),JSON.stringify(st));
 for (const [who,t] of [['cashier',c],['company',x],['warehouse',w],['nobody',null]]) for (const path of ['/api/company-admin/accounts','/api/insights/day']) { r=await req(t,'GET',path); ok(who+' blocked from '+path,[401,403].includes(r.s),r.s); }
 // returns need approval
 await req(c,'POST','/api/shifts/open',{startCash:50});
 r=await req(c,'POST','/api/transactions',{items:[{id:p.id,qty:2}],total:20,paymentMethod:'cash',status:'completed'}); const tx=r.j.transactionId; ok('cash sale',r.s===200,JSON.stringify(r));
 const ret=(t,extra={})=>req(t,'POST','/api/transactions',{isReturn:true,originalTransactionId:tx,items:[{id:p.id,qty:1}],...extra});
 r=await ret(c); ok('cashier return needs a code',r.s===403,r.s+JSON.stringify(r.j));
 r=await ret(c,{overrideCode:'123456'}); ok('default code refused',r.s===403,r.s);
 const code=(await req(a,'POST','/api/settings/auth-code',{})).j; const value=code.code||code.authCode||code.credit_auth_code;
 r=await ret(c,{overrideCode:value}); ok('return with manager code',r.s===200,JSON.stringify([code,r.j]));
 r=await ret(a); ok('manager returns without code',r.s===200,JSON.stringify(r.j));
 r=await req(a,'GET','/api/insights/day'); const t=r.j.totals||{}; ok('report builds',r.s===200,JSON.stringify(r.j));
 ok('report: sales 1, returns 20, net 0',t.count===1&&t.returned===20&&t.net===0,JSON.stringify(t));
 ok('report has cashier, shift, company sections',r.j.cashiers?.length&&r.j.shifts?.length&&r.j.company?.length,JSON.stringify({s:r.j.shifts,c:r.j.company}));
 r=await req(a,'GET','/api/insights/day?from=2026-13-40'); ok('bad date refused',r.s===400,r.s);
 // person in charge sets own prices; manager records payment
 r=await req(y,'PUT',`/api/company/prices/${p.id}`,{price:7}); ok('person in charge sets own price',r.s===200&&await priceFor(y)===7,JSON.stringify(r)); ok('other account and shop untouched',await priceFor(c)===10&&await priceFor(x)===9);
 r=await req(y,'POST','/api/company/prices-adjust',{percent:-10}); ok('own percentage',r.s===200&&await priceFor(y)===9,JSON.stringify(r));
 for (const t of [c,w,null]) { r=await req(t,'PUT',`/api/company/prices/${p.id}`,{price:1}); ok('non-company cannot use it',[401,403].includes(r.s),r.s); }
 const list=(await req(a,'GET',`/api/company-admin/${ax.id}/invoices`)).j; const due=list.find(i=>i.status!=='Paid'); ok('manager sees unpaid invoice',!!due,JSON.stringify(list));
 r=await req(c,'POST',`/api/company-admin/${ax.id}/invoices/${due.id}/payment`,{amount:1}); ok('cashier cannot record payment',r.s===403,r.s);
 r=await req(a,'POST',`/api/company-admin/${ax.id}/invoices/${due.id}/payment`,{amount:Number(due.total_amount)}); const after=(await req(a,'GET',`/api/company-admin/${ax.id}/invoices`)).j.find(i=>i.id===due.id); ok('manager marks paid',r.s===200&&after.status==='Paid',JSON.stringify([r,after]));
 const rec=(await req(c,'POST','/api/transactions',{items:[{id:p.id,qty:1}],total:10,paymentMethod:'cash',status:'completed'})).j.receiptNumber; ok('receipt is short and numeric',/^RCP\d{12,14}$/.test(rec),rec);
 r=await req(x,'POST','/api/company/quick-sale',{items:[{product_id:p.id,quantity:2,unit_price:12.5}],total:25,type:'proforma',skip_stock:true,payment_method:'Cash'}); ok('price raised on one quote',r.s===200&&r.j.total===25,JSON.stringify(r));
 r=await req(x,'POST','/api/company/quick-sale',{items:[{product_id:p.id,quantity:1,unit_price:-3}],total:-3,payment_method:'Cash'}); ok('negative price ignored',r.s===422,JSON.stringify(r));
 r=await req(a,'PUT',`/api/company-admin/${ax.id}/prices/${p.id}`,{price:1}); ok('manager portal cannot price',[403,404].includes(r.s),r.s);
 console.log('failures',fails);
})();
