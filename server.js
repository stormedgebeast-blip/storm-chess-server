import http from "node:http";
import crypto from "node:crypto";
import { WebSocketServer } from "ws";
import { Chess } from "chess.js";

const PORT=Number(process.env.PORT||3000);
const players=new Map(), sockets=new Map(), games=new Map(), rooms=new Map();
let queue=[];
const TIMES=[[60,0],[180,0],[180,2],[300,0],[600,0],[900,10],[0,0]];
const other=c=>c==="w"?"b":"w";
const send=(ws,m)=>{if(ws?.readyState===1)ws.send(JSON.stringify(m));};
const top=()=>[...players.values()].filter(p=>p.games>0).sort((a,b)=>b.rating-a.rating).slice(0,20).map(p=>({name:p.name,rating:p.rating,games:p.games}));
const server=http.createServer((req,res)=>{
 const p=new URL(req.url,"http://localhost").pathname;
 if(p==="/healthz"){res.writeHead(200,{"content-type":"text/plain"});return res.end("ok");}
 if(p==="/api/leaderboard"){res.writeHead(200,{"content-type":"application/json","access-control-allow-origin":"*"});return res.end(JSON.stringify(top()));}
 res.writeHead(200,{"content-type":"text/plain"});res.end("Storm Chess matchmaking server is online.");
});
const wss=new WebSocketServer({server,maxPayload:4096});
function broadcast(){for(const ws of sockets.values())send(ws,{t:"online",n:sockets.size});}
function start(a,b,tc,colA){
 const [w,bl]=colA==="w"?[a,b]:[b,a], [secs,inc]=TIMES[tc]||TIMES[1];
 const g={id:crypto.randomUUID(),chess:new Chess(),pl:{w, b:bl},tok:{w:w.token,b:bl.token},tc,inc:inc*1000,timed:secs>0,clocks:{w:secs*1000,b:secs*1000},last:Date.now(),over:false,draw:null};
 games.set(w.token,g);games.set(bl.token,g);queue=queue.filter(q=>q.ws!==a&&q.ws!==b);
 for(const [code,r] of rooms)if(r.ws===a||r.ws===b)rooms.delete(code);
 for(const c of ["w","b"]){const o=players.get(g.tok[other(c)]);send(g.pl[c],{t:"start",id:g.id,color:c,tc,opp:{name:o.name,rating:o.rating},clocks:{...g.clocks},moves:[]});}
 arm(g);
}
function snapshot(g){const c={...g.clocks};if(g.timed&&!g.over&&g.chess.history().length>=2)c[g.chess.turn()]-=Date.now()-g.last;c.w=Math.max(0,Math.round(c.w));c.b=Math.max(0,Math.round(c.b));return c;}
function arm(g){if(g.over||!g.timed||g.chess.history().length<2)return;clearTimeout(g.timer);const c=g.chess.turn();g.timer=setTimeout(()=>{if(!g.over&&g.chess.turn()===c)finish(g,other(c),"Time out");},Math.max(0,g.clocks[c])+100);}
function expected(a,b){return 1/(1+10**((b-a)/400));}
function finish(g,winner,reason){
 if(g.over)return;g.over=true;clearTimeout(g.timer);
 const rated=g.chess.history().length>=2;
 const a=players.get(g.tok.w),b=players.get(g.tok.b);let dw=0,db=0;
 if(rated){const k=p=>p.games<30?40:p.games<100?24:16,sw=winner==="w"?1:winner==="d"?.5:0;
 dw=Math.round(k(a)*(sw-expected(a.rating,b.rating)));db=Math.round(k(b)*((1-sw)-expected(b.rating,a.rating)));
 a.rating=Math.max(100,a.rating+dw);b.rating=Math.max(100,b.rating+db);a.games++;b.games++;}
 for(const c of ["w","b"]){const p=players.get(g.tok[c]),delta=c==="w"?dw:db;send(g.pl[c],{t:"over",res:winner==="d"?"draw":winner===c?"win":"loss",reason: rated?reason:"Game aborted",rated,delta,rating:p.rating,games:p.games});}
 games.delete(g.tok.w);games.delete(g.tok.b);
}
function play(g,c,m){
 if(g.over||g.chess.turn()!==c||!/^([a-h][1-8])$/.test(m.from)||!/^([a-h][1-8])$/.test(m.to))return;
 const now=Date.now(),elapsed=now-g.last,ply=g.chess.history().length;
 try{g.chess.move({from:m.from,to:m.to,promotion:["q","r","b","n"].includes(m.promotion)?m.promotion:"q"});}catch{return send(g.pl[c],{t:"err",msg:"Illegal move"});}
 if(g.timed&&ply>=2){g.clocks[c]-=elapsed;if(g.clocks[c]<=0){g.clocks[c]=0;return finish(g,other(c),"Time out");}}
 g.last=now;if(g.timed&&g.chess.history().length>2)g.clocks[c]+=g.inc;
 const msg={t:"move",by:c,from:m.from,to:m.to,promotion:m.promotion,clocks:snapshot(g)};
 send(g.pl.w,msg);send(g.pl.b,msg);
 const ch=g.chess;
 if(ch.isCheckmate())finish(g,c,"Checkmate");
 else if(ch.isDraw())finish(g,"d",ch.isStalemate()?"Stalemate":"Draw");
 else arm(g);
}
function match(){
 queue=queue.filter(q=>q.ws.readyState===1);
 for(let i=0;i<queue.length;i++)for(let j=i+1;j<queue.length;j++){
  const a=queue[i],b=queue[j];if(a.tc!==b.tc||a.ws.token===b.ws.token)continue;
  const range=100+Math.max(Date.now()-a.since,Date.now()-b.since)/1000*20;
  if(Math.abs(players.get(a.ws.token).rating-players.get(b.ws.token).rating)<=range){start(a.ws,b.ws,a.tc,Math.random()<.5?"w":"b");return match();}
 }
}
setInterval(match,1200);
setInterval(()=>{const now=Date.now();for(const [c,r] of rooms)if(r.exp<now||r.ws.readyState!==1)rooms.delete(c);},20000);
function auth(ws,m){
 const name=String(m.name||"").replace(/[^\p{L}\p{N} _.-]/gu,"").trim().slice(0,14);
 if(name.length<2)return send(ws,{t:"autherr",msg:"Name must be 2-14 letters/numbers"});
 let token=typeof m.token==="string"&&players.has(m.token)?m.token:null;
 if([...players].some(([t,p])=>t!==token&&p.name.toLowerCase()===name.toLowerCase()))return send(ws,{t:"autherr",msg:"That name is taken — pick another"});
 if(!token){token=crypto.randomBytes(16).toString("hex");players.set(token,{name,rating:1200,games:0});}else players.get(token).name=name;
 const old=sockets.get(token);if(old&&old!==ws)old.close();
 ws.token=token;sockets.set(token,ws);const p=players.get(token);
 send(ws,{t:"authed",name:p.name,token,rating:p.rating,games:p.games});broadcast();
}
wss.on("connection",ws=>{
 ws.on("message",raw=>{
  let m;try{m=JSON.parse(raw);}catch{return;}if(!m||typeof m.t!=="string")return;
  if(m.t==="auth")return auth(ws,m);if(!ws.token)return;
  const g=games.get(ws.token),c=g?(g.tok.w===ws.token?"w":"b"):null,opp=g?.pl[other(c)];
  switch(m.t){
   case "lb":return send(ws,{t:"lb",rows:top()});
   case "queue":{if(g)return send(ws,{t:"err",msg:"You are already in a game"});const tc=TIMES[m.tc]?m.tc|0:1;queue=queue.filter(q=>q.ws!==ws);queue.push({ws,tc,since:Date.now()});send(ws,{t:"queued"});return match();}
   case "cancel":queue=queue.filter(q=>q.ws!==ws);return;
   case "create":{if(g)return send(ws,{t:"err",msg:"You are already in a game"});const code=crypto.randomBytes(4).toString("hex").slice(0,6).toUpperCase();rooms.set(code,{ws,tc:TIMES[m.tc]?m.tc|0:1,col:["w","b"].includes(m.col)?m.col:"r",exp:Date.now()+900000});return send(ws,{t:"created",code});}
   case "join":{const code=String(m.code||"").toUpperCase(),r=rooms.get(code);if(!r||r.ws.readyState!==1)return send(ws,{t:"err",msg:"No open game with that code"});if(r.ws.token===ws.token)return send(ws,{t:"err",msg:"You cannot join your own game"});if(g||games.has(r.ws.token))return send(ws,{t:"err",msg:"A player is already in a game"});rooms.delete(code);return start(r.ws,ws,r.tc,r.col==="r"?(Math.random()<.5?"w":"b"):r.col);}
   case "move":if(g)return play(g,c,m);return;
   case "resign":if(g)return finish(g,other(c),"Resignation");return;
   case "draw":if(g){g.draw=c;send(opp,{t:"draw"});}return;
   case "drawOK":if(g&&g.draw===other(c))finish(g,"d","Draw by agreement");return;
   case "drawNo":if(g){g.draw=null;send(opp,{t:"drawNo"});}return;
   case "emote":if(g&&["👍","😅","🔥","GG","⏳ Hurry"].includes(m.v))send(opp,{t:"emote",v:m.v});return;
   case "rematch":return send(opp,{t:"rematch"});
  }
 });
 ws.on("close",()=>{queue=queue.filter(q=>q.ws!==ws);for(const [code,r] of rooms)if(r.ws===ws)rooms.delete(code);if(ws.token&&sockets.get(ws.token)===ws)sockets.delete(ws.token);broadcast();});
});
server.listen(PORT,()=>console.log("Storm Chess server listening on "+PORT));
