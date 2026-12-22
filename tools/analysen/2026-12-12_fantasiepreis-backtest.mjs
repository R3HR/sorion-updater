// BUG-069: Woran erkennt man ein Fantasie-Angebot, und ab wann darf es nicht mehr zaehlen?
// Walk-Forward mit der echten Formel (lib/fmv.mjs): je Manager-Verkauf sieht sie nur Verkaeufe VOR der
// damaligen Schaetzung und den Floor von damals. Verglichen: drei Bezugsgroessen (eigener Wert, Schnitt
// der letzten 10, hoechster der letzten 10) und vier Grenzen. Ausgabe je Zelle: Median / P90 / Anteil > 100 % Fehler.
// Eingabe: Verzeichnis mit JSON-Auszuegen aus fmv_accuracy, Dateien <scarcity>.<eligibility>.<n>.json, je Karte
// "sale_at,est_at,sale_price,floor_est,fmv_est,dealtype(O/A/P),avg_sales_est;..." aufsteigend nach sale_at.
import { readFileSync, readdirSync } from 'node:fs';
import { calculateFMV, CLASSIC_PROFILE } from '../../lib/fmv.mjs';
const dir=process.argv[2],DEAL={O:'TokenOffer',A:'TokenAuction',P:'TokenPrimaryOffer'},SPLIT=Date.parse('2026-11-20')/1000,T=[];
for(const f of readdirSync(dir)){const [sc,el]=f.split('.'),raw=readFileSync(`${dir}/${f}`,'utf8');
 for(const r of JSON.parse(raw.slice(raw.indexOf('{'))).rows){
  const S=r.v.split(';').map(x=>{const p=x.split(',');return{at:+p[0],est:+p[1],eur:+p[2],floor:+p[3]||null,deal:DEAL[p[5]],avg:+p[6]||null}});
  const sales=S.map(s=>({date:new Date(s.at*1000).toISOString(),eur:s.eur,deal:s.deal,at:s.at}));
  for(const t of S){ if(t.deal!=='TokenOffer'||!t.floor||!t.avg||t.est<Date.parse('2026-10-19')/1000||t.at-t.est>5*86400)continue;
   const prior=sales.filter(s=>s.at<t.est).reverse().slice(0,20);const o={...(el==='classic'?CLASSIC_PROFILE:{}),scarcity:sc,eligibility:el};
   const pure=calculateFMV(prior,t.floor,t.est*1000,{...o,floorFantasy:0}),now=calculateFMV(prior,t.floor,t.est*1000,{...o,floorFantasy:Infinity}); if(!pure)continue;
   const mx=Math.max(...prior.slice(0,10).map(s=>s.eur));
   const v310=calculateFMV(prior,t.floor,t.est*1000,o);
   T.push({v310,late:t.at>=SPLIT,p:t.eur,pure,now,fl:t.floor,ref:{wert:pure,schnitt:Math.max(pure,t.avg),hoechster:Math.max(pure,t.avg,mx)}});}}}
const q=(a,x)=>a.sort((m,n)=>m-n)[Math.floor(x*(a.length-1))];
const m=(L,fn)=>{const a=L.map(t=>Math.abs(fn(t)-t.p)/t.p);return [100*q([...a],.5),100*q([...a],.9),100*a.filter(x=>x>1).length/a.length].map(x=>+x.toFixed(1)).join(' / ')};
for(const ref of ['wert','schnitt','hoechster']){console.log('\nBezug:',ref,'  (Median / P90 / >100%)');
 for(const [a,b] of [[1.5,2],[2,3],[3,4],[4,5],[5,7],[7,10],[10,1e9]]){const L=T.filter(t=>t.fl/t.ref[ref]>a&&t.fl/t.ref[ref]<=b);if(L.length>4)console.log(`  ${a}-${b}x n ${L.length}`.padEnd(26),'mit Angebot',m(L,t=>t.now).padEnd(24),'nur Verkaeufe',m(L,t=>t.pure))}}
const hard=T.filter(t=>t.fl/t.pure>2);
for(const late of [false,true]){console.log(late?'\nPRUEFUNG ab 20.11.':'\nAUSWAHL vor 20.11.','| Ziele mit Angebot > 2x Wert:',hard.filter(t=>t.late===late).length,'| alle:',T.filter(t=>t.late===late).length);
 const out={};for(const [k,fn] of [['v3.9',t=>t.now],['v3.10 (lib)',t=>t.v310]])out[k]=[hard,T].map(X=>m(X.filter(t=>t.late===late),fn));
 for(const ref of ['wert','schnitt','hoechster'])for(const K of [2,3,4,5])out[`${ref} ${K}x`]=[hard,T].map(X=>m(X.filter(t=>t.late===late),t=>t.fl/t.ref[ref]>K?t.pure:t.now));
 for(const k in out)console.log('  '+k.padEnd(14),'schwierige',out[k][0].padEnd(22),'alle',out[k][1]);}
