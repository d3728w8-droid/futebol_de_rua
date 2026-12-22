// Each match runs the same physics and skeleton code as the game, without a GPU.
const fs = require('node:fs');
const vm = require('node:vm');
const readline = require('node:readline');
const noop = () => {};
const drawing = new Proxy({
 createImageData:(w,h)=>({data:new Uint8ClampedArray(w*h*4)}),
 createLinearGradient:()=>({addColorStop:noop}),createRadialGradient:()=>({addColorStop:noop}),
 measureText:()=>({width:16})
},{get:(obj,key)=>obj[key]??noop});
function element(){
 const classes=new Set();
 return {style:{setProperty:noop},dataset:{},children:[],value:'',hidden:false,
  classList:{add:x=>classes.add(x),remove:x=>classes.delete(x),toggle:noop,contains:x=>classes.has(x)},
  addEventListener:noop,setAttribute:noop,removeAttribute:noop,querySelector:()=>element(),querySelectorAll:()=>[],
  appendChild:noop,append:noop,prepend:noop,replaceChildren(...nodes){this.children=nodes;},close:noop,showModal:noop,getContext:()=>drawing,
  getBoundingClientRect:()=>({width:300,height:200,left:0,top:0})};
}
const elements=new Map();
const document={body:element(),createElement:element,querySelectorAll:()=>[],addEventListener:noop,
 getElementById(id){if(!elements.has(id))elements.set(id,element());return elements.get(id);}};
const write=message=>process.stdout.write(JSON.stringify(message)+'\n');
const runtime={simulationOnly:true,document,console:{log:noop,warn:noop,error:console.error},
 serverRenderer:{domElement:element(),shadowMap:{},setSize:noop,getContext:()=>({getContextAttributes:()=>({})})},
 navigator:{userAgent:'Android'},innerWidth:320,innerHeight:240,performance,crypto:globalThis.crypto,
 addEventListener:noop,matchMedia:()=>({matches:true}),requestAnimationFrame:noop,
 setTimeout,clearTimeout,setInterval,clearInterval,URL,
 emitPacket(slot,data){
  if(typeof data==='string')write({slot,text:data});
  else write({slot,bytes:Buffer.from(data).toString('base64')});
 }};
runtime.window=runtime;
vm.createContext(runtime);
const html=fs.readFileSync(__dirname+'/index.html','utf8');
for(const [,source] of html.matchAll(/<script>([\s\S]*?)<\/script>/g))vm.runInContext(source,runtime,{filename:'game.js'});
let prepared=false;
readline.createInterface({input:process.stdin}).on('line',line=>{
 const m=JSON.parse(line);
 if(!prepared){
  prepared=true;
  const endsAt=runtime.startSimulation(m.size,m.limits,m.mode);
  write({ready:true,endsAt});
 }else if(m.begin){runtime.beginClock();setInterval(runtime.stepSimulation,16);}
 else runtime.applyInput(m.slot,m.text);
}).on('close',()=>process.exit());
