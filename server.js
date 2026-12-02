// سيرفر "كورة الدواير" أونلاين - من غير أي مكتبات (Node 16+). تشغيل: node server.js
// بيطابق أي لاعبين تلقائي (كمبيوتر/موبايل) وبيخدّم index.html للموبايل على نفس العنوان.
const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const PORT=process.env.PORT||8080,all=new Set();let waiting=null;
const web=http.createServer((q,r)=>{
 if(q.url=='/health'){r.end('ok');return}
 try{r.writeHead(200,{'content-type':'text/html; charset=utf-8'});r.end(fs.readFileSync(path.join(__dirname,'index.html')))}catch(e){r.end('index.html not found')}});
web.on('upgrade',(req,sock)=>{
 const key=req.headers['sec-websocket-key'];if(!key){sock.destroy();return}
 sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+crypto.createHash('sha1').update(key+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64')+'\r\n\r\n');
 const c={sock,peer:null,buf:Buffer.alloc(0),tm:0};all.add(c);sock.setNoDelay(true);
 sock.on('data',d=>{c.buf=Buffer.concat([c.buf,d]);parse(c)});
 sock.on('close',()=>drop(c));sock.on('error',()=>drop(c))});
function frame(s){const p=Buffer.from(s),n=p.length;let h;
 if(n<126)h=Buffer.from([0x81,n]);else if(n<65536){h=Buffer.alloc(4);h[0]=0x81;h[1]=126;h.writeUInt16BE(n,2)}else{h=Buffer.alloc(10);h[0]=0x81;h[1]=127;h.writeBigUInt64BE(BigInt(n),2)}
 return Buffer.concat([h,p])}
function send(c,s){if(!c.sock.destroyed)c.sock.write(frame(s))}
function parse(c){
 while(c.buf.length>=2){
  const b=c.buf,op=b[0]&15,mk=b[1]&128;let len=b[1]&127,off=2;
  if(len==126){if(b.length<4)return;len=b.readUInt16BE(2);off=4}else if(len==127){if(b.length<10)return;len=Number(b.readBigUInt64BE(2));off=10}
  if(len>1e6){c.sock.destroy();return}
  if(mk)off+=4;if(b.length<off+len)return;
  let d=Buffer.from(b.subarray(off,off+len));if(mk){const m=b.subarray(off-4,off);for(let i=0;i<d.length;i++)d[i]^=m[i&3]}
  c.buf=b.subarray(off+len);
  if(op==8){c.sock.end();return}
  if(op==9){c.sock.write(Buffer.from([0x8a,0]));continue}
  if(op==1)onMsg(c,d.toString())}}
function onMsg(c,s){
 let m;try{m=JSON.parse(s)}catch(e){return}
 if(m.t=='q'&&!c.peer){c.tm=m.tm|0;
  if(waiting&&waiting!==c&&!waiting.sock.destroyed){const a=waiting;waiting=null;a.peer=c;c.peer=a;
   send(a,JSON.stringify({t:'m',r:0,tm:c.tm}));send(c,JSON.stringify({t:'m',r:1,tm:a.tm}))}
  else waiting=c}
 else if(c.peer)send(c.peer,s)}
function drop(c){all.delete(c);if(waiting===c)waiting=null;if(c.peer){send(c.peer,'{"t":"left"}');c.peer.peer=null;c.peer=null}}
setInterval(()=>{for(const c of all)if(!c.sock.destroyed)c.sock.write(Buffer.from([0x89,0]))},25000);
web.listen(PORT,()=>console.log('كورة الدواير - السيرفر شغال على بورت '+PORT));
