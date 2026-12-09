const http = require('http');
const fs = require('fs');
const path = require('path');
const os = require('os');
const { WebSocketServer, WebSocket } = require('ws');
const QRCode = require('qrcode');

const PORT = Number(process.env.PORT || 3000);
const ROOT = path.join(__dirname, 'public');
const rooms = new Map();
const questions = [
  {level:'VOCABULARY', q:'Which word means “hạnh phúc”?', choices:['Hungry','Happy','Tired','Angry'], a:1, explain:'Happy means hạnh phúc.'},
  {level:'VOCABULARY', q:'Choose the opposite of “expensive”.', choices:['Cheap','Large','Beautiful','Difficult'], a:0, explain:'Cheap means not expensive.'},
  {level:'VOCABULARY', q:'What is the plural of “child”?', choices:['Childs','Childes','Children','Childrens'], a:2, explain:'The plural form is children.'},
  {level:'VOCABULARY', q:'Which one is a school subject?', choices:['Swimming','Mathematics','Breakfast','Weekend'], a:1, explain:'Mathematics is a school subject.'},
  {level:'VOCABULARY', q:'What does “borrow” mean?', choices:['Cho mượn','Mượn','Mua','Bán'], a:1, explain:'Borrow means to take and use something temporarily.'},
  {level:'GRAMMAR', q:'She ___ to school every day.', choices:['go','goes','going','gone'], a:1, explain:'Use goes with he, she, and it in the present simple.'},
  {level:'GRAMMAR', q:'They ___ watching a movie now.', choices:['is','am','are','be'], a:2, explain:'They are + verb-ing.'},
  {level:'GRAMMAR', q:'I have lived here ___ 2020.', choices:['for','since','at','during'], a:1, explain:'Use since with a starting point in time.'},
  {level:'GRAMMAR', q:'Choose the correct sentence.', choices:['He don’t like tea.','He doesn’t likes tea.','He doesn’t like tea.','He not like tea.'], a:2, explain:'After doesn’t, use the base verb.'},
  {level:'GRAMMAR', q:'Yesterday, we ___ football.', choices:['play','plays','played','playing'], a:2, explain:'Yesterday signals the past simple.'},
  {level:'DAILY LIFE', q:'What should you say when you meet someone for the first time?', choices:['Good night','Nice to meet you','See you yesterday','I am boring'], a:1, explain:'“Nice to meet you” is a polite greeting.'},
  {level:'DAILY LIFE', q:'Which is a healthy daily habit?', choices:['Skipping every meal','Sleeping very late','Drinking enough water','Never exercising'], a:2, explain:'Drinking enough water supports good health.'},
  {level:'DAILY LIFE', q:'Your friend says “Thank you”. You reply…', choices:['You’re welcome','I’m sorry','Good luck','Excuse me'], a:0, explain:'“You’re welcome” is a natural reply.'},
  {level:'DAILY LIFE', q:'Which question asks about someone’s hobby?', choices:['Where are you from?','What do you do for fun?','How old are you?','What time is it?'], a:1, explain:'A hobby is an activity someone enjoys.'},
  {level:'DAILY LIFE', q:'You want someone to repeat. What can you say?', choices:['Could you say that again, please?','I don’t care.','Be quiet.','Never mind you.'], a:0, explain:'This is a polite way to ask for repetition.'},
  {level:'FINAL CHALLENGE', q:'Complete the sentence: If it rains, I ___ at home.', choices:['stay','stays','staying','stayed'], a:0, explain:'First conditional: If + present simple, will + base verb. “I stay” can also describe a general result; the intended option is stay.'},
  {level:'FINAL CHALLENGE', q:'Which sentence is in the present perfect?', choices:['I saw that film.','I am seeing that film.','I have seen that film.','I see that film yesterday.'], a:2, explain:'Present perfect: have/has + past participle.'},
  {level:'FINAL CHALLENGE', q:'Choose the best response: “Would you mind opening the window?”', choices:['Not at all.','Yes, I would window.','I am a window.','No, I mind not.'], a:0, explain:'“Not at all” politely agrees to the request.'},
  {level:'FINAL CHALLENGE', q:'Which word is closest in meaning to “improve”?', choices:['Make better','Make smaller','Forget','Break'], a:0, explain:'Improve means to make or become better.'},
  {level:'FINAL CHALLENGE', q:'Choose the correct comparative form of “good”.', choices:['Gooder','More good','Best','Better'], a:3, explain:'The comparative form of good is better.'}
];

function getLanIP(){
  const nets=os.networkInterfaces();
  for(const list of Object.values(nets)) for(const n of (list||[])) if(n.family==='IPv4'&&!n.internal) return n.address;
  return 'localhost';
}
function safeName(s){return String(s||'').trim().replace(/[<>\u0000-\u001f]/g,'').slice(0,24)||'Player';}
function send(ws,obj){if(ws.readyState===WebSocket.OPEN) ws.send(JSON.stringify(obj));}
function snapshot(room){return {type:'state',code:room.code,phase:room.phase,players:[...room.players.values()].map(p=>({id:p.id,name:p.name,answered:p.answered})),score:room.score,questionIndex:room.index,total:questions.length,question:room.phase==='question'?{level:questions[room.index].level,text:questions[room.index].q,choices:questions[room.index].choices}:null,answeredCount:[...room.players.values()].filter(p=>p.answered).length,history:room.history.slice(-5),message:room.message};}
function broadcast(room){const data=snapshot(room); for(const c of room.clients) send(c,data);}
function newCode(){let c; do{c=Math.random().toString(36).slice(2,6).toUpperCase();}while(rooms.has(c)); return c;}

const server=http.createServer(async(req,res)=>{
  const u=new URL(req.url,'http://localhost');
  if(u.pathname==='/qr'){
    const text=u.searchParams.get('text')||'';
    try{const png=await QRCode.toBuffer(text,{width:360,margin:2,errorCorrectionLevel:'M'});res.writeHead(200,{'Content-Type':'image/png','Cache-Control':'no-store'});res.end(png);}catch(e){res.writeHead(400);res.end('Invalid QR request');}return;
  }
  let p=u.pathname==='/'?'/index.html':decodeURIComponent(u.pathname);
  const file=path.normalize(path.join(ROOT,p));
  if(!file.startsWith(ROOT)){res.writeHead(403);res.end('Forbidden');return;}
  fs.readFile(file,(err,data)=>{if(err){res.writeHead(404);res.end('Not found');return;}const ext=path.extname(file);const types={'.html':'text/html; charset=utf-8','.css':'text/css','.js':'text/javascript'};res.writeHead(200,{'Content-Type':types[ext]||'application/octet-stream'});res.end(data);});
});
const wss=new WebSocketServer({server});
wss.on('connection',ws=>{
  ws.on('message',raw=>{
    let m;try{m=JSON.parse(raw);}catch{return;}
    if(m.type==='create'){
      const code=newCode();const room={code,host:ws,clients:new Set([ws]),players:new Map(),phase:'lobby',score:0,index:0,history:[],message:'Waiting for everyone to join.'};
      rooms.set(code,room);ws.room=code;ws.role='host';send(ws,{type:'created',code});broadcast(room);return;
    }
    const room=rooms.get(String(m.code||'').toUpperCase());
    if(!room){send(ws,{type:'error',message:'Room not found. Check the code and try again.'});return;}
    if(m.type==='join'){
      if(room.phase!=='lobby'){send(ws,{type:'error',message:'This game has already started.'});return;}
      if(room.players.size>=60){send(ws,{type:'error',message:'This room is full.'});return;}
      const id=Math.random().toString(36).slice(2,10);const player={id,name:safeName(m.name),answered:false};room.players.set(id,player);room.clients.add(ws);ws.room=room.code;ws.role='player';ws.playerId=id;send(ws,{type:'joined',id,code:room.code});broadcast(room);return;
    }
    if(ws.room!==room.code){send(ws,{type:'error',message:'You are not connected to this room.'});return;}
    if(m.type==='start'&&ws.role==='host'){
      if(room.players.size<1){send(ws,{type:'error',message:'At least one player must join first.'});return;}
      room.phase='question';room.index=0;room.score=0;room.history=[];room.message='Work together and choose the best answer!';for(const p of room.players.values())p.answered=false;broadcast(room);return;
    }
    if(m.type==='answer'&&ws.role==='player'&&room.phase==='question'){
      const p=room.players.get(ws.playerId);if(!p||p.answered)return;p.answered=true;
      const q=questions[room.index];const correct=Number(m.choice)===q.a;if(correct)room.score+=10;
      room.history.push({name:p.name,correct,points:correct?10:0});
      send(ws,{type:'feedback',correct,explain:q.explain,correctIndex:q.a});broadcast(room);return;
    }
    if(m.type==='next'&&ws.role==='host'){
      if(room.index<questions.length-1){room.index++;for(const p of room.players.values())p.answered=false;room.phase='question';room.message='Next challenge!';}
      else{room.phase='finished';room.message='Quest completed! Great teamwork!';}
      broadcast(room);return;
    }
    if(m.type==='reset'&&ws.role==='host'){
      room.phase='lobby';room.index=0;room.score=0;room.history=[];room.message='New quest ready. Waiting for players.';for(const p of room.players.values())p.answered=false;broadcast(room);return;
    }
  });
  ws.on('close',()=>{const room=rooms.get(ws.room);if(!room)return;room.clients.delete(ws);if(ws.role==='player')room.players.delete(ws.playerId);if(ws.role==='host'){room.message='Host disconnected. The room is closed.';for(const c of room.clients)send(c,{type:'error',message:room.message});rooms.delete(room.code);}else broadcast(room);});
});
server.listen(PORT,'0.0.0.0',()=>{console.log(`Study Quest running at http://localhost:${PORT}`);console.log(`For phones on the same Wi-Fi: http://${getLanIP()}:${PORT}`);});
