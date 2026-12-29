// Adaptador de sala en tiempo real sobre Supabase Realtime.
//   sala.presence(patch)      mezcla campos en mi estado; null borra. Devuelve una promesa.
//   sala.onPeers(fn,onError)  entrega {peers:[{peer,presence,sameTab}]}, incluyéndome a mí.
//   sala.onConnection(fn)     true/false.
//   sala.close()
// Presence solo dice quién está conectado: Supabase cierra el canal si un cliente llama
// a track() más de 5 veces en 30 s. El estado de cada jugador viaja por Broadcast.
{
const GRACIA=6000;    // recargar la página no cuenta como irse
const REPETIR=20000;  // Broadcast no garantiza la entrega: se repite el estado cada tanto
const VACIO=Object.freeze({});
const obj=x=>x!==null&&typeof x=='object';
const igual=(a,b)=>{if(a===b)return true;if(!obj(a)||!obj(b)||Array.isArray(a)!=Array.isArray(b))return false;
 const k=Object.keys(a);return k.length==Object.keys(b).length&&k.every(x=>Object.hasOwn(b,x)&&igual(a[x],b[x]))};
// Conserva la identidad de lo que no cambió, también campo por campo.
const conservar=(antes,ahora)=>{if(igual(antes,ahora))return antes;const r={};
 for(const k of Object.keys(ahora))r[k]=igual(antes[k],ahora[k])?antes[k]:ahora[k];return r};
const azar=n=>Array.from(crypto.getRandomValues(new Uint8Array(n)),b=>b.toString(16).padStart(2,'0')).join('');

window.abrirSala=codigo=>{
 const {url,key}=window.SUPABASE_CONFIG||{};
 // El mismo id tras recargar, para volver como el mismo jugador.
 const guardado='dilemas-yo:'+codigo;let yo;
 try{yo=sessionStorage.getItem(guardado)}catch{}
 if(!yo){yo=azar(8);try{sessionStorage.setItem(guardado,yo)}catch{}}

 let mio=VACIO,n=0,cliente=null,canal=null,turno=0,conectado=false,cerrada=false,desde=Date.now(),oculta=0;
 let avisoPeers=null,avisoCon=null,avisar=0,responder=0;
 const estados=new Map(),presentes=new Set(),saliendo=new Map();

 const emitir=()=>{if(!avisar)avisar=setTimeout(()=>{avisar=0;if(cerrada)return;
  const ids=[...new Set([yo,...presentes])].sort();
  avisoPeers?.({peers:ids.map(id=>({peer:id,presence:id==yo?mio:estados.get(id)?.s||VACIO,sameTab:id==yo}))})},0)};
 const enviar=async hola=>{if(!conectado)return;n=Math.max(n+1,Date.now());
  await canal.send({type:'broadcast',event:'estado',payload:{de:yo,n,s:mio,hola:!!hola}})};
 const poner=c=>{if(c==conectado)return;conectado=c;desde=Date.now();avisoCon?.(c)};

 const recibir=m=>{if(!obj(m)||typeof m.de!='string'||m.de==yo||!Number.isFinite(m.n)||!obj(m.s)||Array.isArray(m.s))return;
  const antes=estados.get(m.de);
  if(!antes||m.n>antes.n){const s=conservar(antes?.s||VACIO,m.s);estados.set(m.de,{n:m.n,s});if(s!==antes?.s)emitir()}
  // Alguien llegó: todos le mandan su estado, repartidos para no hacer un pico de mensajes.
  if(m.hola&&!responder)responder=setTimeout(()=>{responder=0;enviar().catch(()=>{})},Math.random()*400)};
 const censo=()=>{const ahora=new Set(Object.keys(canal.presenceState()));
  for(const id of ahora){clearTimeout(saliendo.get(id));saliendo.delete(id);presentes.add(id)}
  for(const id of presentes)if(!ahora.has(id)&&!saliendo.has(id))saliendo.set(id,setTimeout(()=>{
   saliendo.delete(id);presentes.delete(id);estados.delete(id);emitir()},GRACIA));
  emitir()};

 const conectar=()=>{const t=++turno;desde=Date.now();
  if(cliente){cliente.realtime.disconnect();cliente=null}
  poner(false);
  cliente=supabase.createClient(url,key,{auth:{persistSession:false,autoRefreshToken:false,detectSessionInUrl:false,storageKey:'dilemas-'+t}});
  canal=cliente.channel('sala-'+codigo,{config:{presence:{key:yo}}});
  const c=canal;
  c.on('presence',{event:'sync'},()=>{if(t==turno)censo()})
   .on('broadcast',{event:'estado'},m=>{if(t==turno)recibir(m.payload)})
   .subscribe(e=>{if(t!=turno||cerrada)return;
    if(e!='SUBSCRIBED')return poner(false);
    poner(true);c.track({}).catch(()=>{});enviar(true).catch(()=>{})})};

 const vigilar=()=>{if(!cerrada&&!conectado&&!document.hidden&&Date.now()-desde>10000)conectar()};
 // Al desbloquear el celular el socket puede parecer abierto y estar muerto.
 const visible=()=>{if(document.hidden){oculta=Date.now();return}if(oculta&&Date.now()-oculta>5000)conectar();oculta=0};
 const enLinea=()=>conectar();
 const relojes=[setInterval(vigilar,3000),setInterval(()=>enviar().catch(()=>{}),REPETIR)];
 document.addEventListener('visibilitychange',visible);addEventListener('online',enLinea);

 const hayRed=!!(url&&key&&window.supabase);
 if(hayRed)conectar();
 return{
  presence(patch){const s={...mio};for(const[k,v]of Object.entries(patch))if(v==null)delete s[k];else s[k]=v;
   const nuevo=conservar(mio,s);if(nuevo===mio)return Promise.resolve();
   mio=nuevo;emitir();return enviar()},
  onPeers(fn,onError){avisoPeers=fn;if(hayRed)emitir();else setTimeout(()=>onError?.(new Error('Falta configurar Supabase')),0)},
  onConnection(fn){avisoCon=fn;setTimeout(()=>{if(!cerrada)fn(conectado)},0)},
  close(){cerrada=true;turno++;relojes.forEach(clearInterval);saliendo.forEach(clearTimeout);clearTimeout(responder);clearTimeout(avisar);
   document.removeEventListener('visibilitychange',visible);removeEventListener('online',enLinea);cliente?.realtime.disconnect()}
 }};
}
